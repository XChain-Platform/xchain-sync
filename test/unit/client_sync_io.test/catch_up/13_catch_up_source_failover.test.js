/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 ********************************************************************/

const assert = require('assert');
const sinon = require('sinon');
const axios = require('axios');
const ClientSync = require('../../../../src/client/sync');
const Utility = require('../../../../src/util');
const HashVerifier = require('../../../../src/client/hash_verifier');

const A = 'http://a:3006';
const B = 'http://b:3006';
const C = 'http://c:3006';

function makeSync(){
    const db = {
        dbName: 'test_db', dbType: 'indexer',
        getLastBlock: sinon.stub().resolves(100),
        getBlockHashRow: sinon.stub().resolves(null),
        getActiveHalt: sinon.stub().resolves(null),
        doQuery: sinon.stub().resolves([])
    };
    const applier = {
        applyBlock: sinon.stub().resolves(), applyFullSnapshot: sinon.stub().resolves(),
        applyIncrementalSnapshot: sinon.stub().resolves()
    };
    const config = {
        SYNC_SOURCES: [A, B, C].join(','),
        VERIFY_HASHES: true, SOURCE_QUORUM: 2, HASH_CONFIRM_TIMEOUT: 5000,
        CLIENT_RECONNECT_DELAY: 5000, BOOTSTRAP_MAX_RETRIES: 0,
        BOOTSTRAP_RETRY_BASE_MS: 1, BOOTSTRAP_RETRY_MAX_MS: 1,
        SNAPSHOT_MAX_CONTENT: 1024, MAX_ROLLBACK_DEPTH: 10
    };
    const sync = new ClientSync('bitcoin', 'mainnet', db, applier, { rollback: sinon.stub().resolves() },
        new HashVerifier(), config, new Utility());
    sinon.stub(sync, 'verifyUnverifiedTail').resolves('ok');
    sinon.stub(sync, 'anchorCheckpointAfterCatchUp').resolves();
    return sync;
}

function httpError(status){
    const err = new Error('Request failed with status code ' + status);
    err.isAxiosError = true;
    err.response = { status };
    return err;
}

function resetError(){
    const err = new Error('socket hang up');
    err.isAxiosError = true;
    err.code = 'ECONNRESET';
    return err;
}

// Download stub: each source in `refusals` rejects with its error, every other
// source serves a snapshot that ends at that source's reported tip.
function stubDownloads(sync, refusals){
    return sinon.stub(sync, 'downloadIncrementalCatchUp').callsFake(async source => {
        if(refusals.has(source)) throw refusals.get(source);
        const index = sync.sources.indexOf(source);
        return { snapshotData: { block_height: sync._sourceLastReportedTip.get(index) }, skipLookups: false };
    });
}

function stubApply(sync){
    return sinon.stub(sync, 'applyIncrementalCatchUpSnapshot').callsFake(async (source, snapshotData) => {
        sync.lastAppliedBlock = snapshotData.block_height;
        return true;
    });
}

function warnText(){
    return console.warn.getCalls().map(c => c.args.join(' ')).join('\n');
}

function registerRefusalTests(){
    it('re-runs a 404 pass on the peer that reports a higher tip', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        const download = stubDownloads(sync, new Map([[A, httpError(404)]]));
        const apply = stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
        assert.strictEqual(apply.firstCall.args[0], B);
        assert.strictEqual(sync._preferredSourceIndex, null);
        assert.strictEqual(sync.primarySource(), A);
        assert.ok(warnText().includes('refused by ' + A + ' (HTTP 404) while ' + B + ' reports tip 150'));
    });

    it('keeps a 404 quiet and local when no peer reports a higher tip', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 100);
        const download = stubDownloads(sync, new Map([[A, httpError(404)]]));

        await sync.runIncrementalCatchUp();

        assert.strictEqual(download.callCount, 1);
        assert.ok(warnText().includes('replica is current or source is behind'));
    });

    it('fails over on a 5xx and on a transport reset', async function(){
        for(const error of [httpError(503), resetError()]){
            const sync = makeSync();
            sync._sourceLastReportedTip.set(1, 150);
            const download = stubDownloads(sync, new Map([[A, error]]));
            stubApply(sync);

            await sync.runIncrementalCatchUp();

            assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
            assert.strictEqual(sync.lastAppliedBlock, 150);
            sinon.restore();
            sinon.stub(console, 'log'); sinon.stub(console, 'warn'); sinon.stub(console, 'error');
        }
    });

    it('tries each peer once, highest reported tip first, then ends the pass', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 140);
        sync._sourceLastReportedTip.set(2, 150);
        const refusals = new Map([[A, httpError(404)], [B, httpError(502)], [C, httpError(404)]]);
        const download = stubDownloads(sync, refusals);
        const run = sinon.spy(sync, 'runIncrementalCatchUp');

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, C, B]);
        assert.strictEqual(run.callCount, 3);
    });
}

function registerBoundaryTests(){
    it('leaves content-length and lookup-page overflows on their own paths', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        const overflow = Object.assign(new Error('maxContentLength size of 1024 exceeded'),
            { isAxiosError: true, code: 'ERR_FR_MAX_CONTENT_LENGTH_EXCEEDED' });
        const download = stubDownloads(sync, new Map([[A, overflow]]));
        const fallback = sinon.stub(sync, 'handleCatchUpContentLengthOverflow').resolves();
        const apply = stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
        assert.strictEqual(apply.firstCall.args[0], B);
        assert.strictEqual(fallback.called, false);

        const lookup = makeSync();
        lookup._sourceLastReportedTip.set(1, 150);
        const pageError = httpError(500);
        sinon.stub(lookup, 'isLookupPageOverflow').callsFake(e => e === pageError);
        const halt = sinon.stub(lookup, 'haltOnLookupPageTooLarge').resolves();
        const pageDownload = stubDownloads(lookup, new Map([[A, pageError]]));
        const pageApply = stubApply(lookup);

        await lookup.runIncrementalCatchUp();

        assert.deepStrictEqual(pageDownload.getCalls().map(c => c.args[0]), [A, B]);
        assert.strictEqual(pageApply.firstCall.args[0], B);
        assert.strictEqual(halt.called, false);
    });

    it('never fails over to an evicted source', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 120);
        sync._sourceLastReportedTip.set(2, 150);
        sync._evictedSources.add(2);
        const download = stubDownloads(sync, new Map([[A, httpError(404)]]));
        stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
    });

    it('keeps a local database fault on the primary', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        sync.db.getLastBlock = sinon.stub().rejects(Object.assign(new Error('connect refused'),
            { code: 'ECONNREFUSED', errno: 2003 }));
        const download = stubDownloads(sync, new Map());
        const run = sinon.spy(sync, 'runIncrementalCatchUp');

        await sync.runIncrementalCatchUp();

        assert.strictEqual(run.callCount, 1);
        assert.strictEqual(download.called, false);
    });
}

function registerOverflowFailoverTests(){
    it('fails over on an overflow error that axios did not tag', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        const overflow = Object.assign(new Error('maxContentLength size of 1024 exceeded'),
            { code: 'ERR_FR_MAX_CONTENT_LENGTH_EXCEEDED' });
        const download = stubDownloads(sync, new Map([[A, overflow]]));
        stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
        assert.strictEqual(sync.lastAppliedBlock, 150);
    });

    it('records every overflowing source when peer failover is exhausted', async function(){
        const sync = makeSync();
        sync._truncatedDepth = 20;
        sync._sourceLastReportedTip.set(1, 150);
        const overflow = Object.assign(new Error('maxContentLength size of 1024 exceeded'),
            { code: 'ERR_FR_MAX_CONTENT_LENGTH_EXCEEDED' });
        const download = stubDownloads(sync, new Map([[A, overflow], [B, overflow]]));
        sinon.stub(sync, 'persistHalt').resolves();

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [A, B]);
        assert.deepStrictEqual(sync._halted.sources, [A, B]);
        assert.strictEqual(sync._halted.reason, 'catch-up-too-large');
    });

    it('fails over when a tail lookup page exceeds the response limit', async function(){
        const sync = makeSync();
        sync._truncatedDepth = 20;
        sync._verifiedTip = 90;
        sync._sourceLastReportedTip.set(1, 150);
        sinon.stub(sync, 'tracksVerifiedTip').returns(true);
        const overflow = Object.assign(new Error('maxContentLength size of 1024 exceeded'), {
            code: 'ERR_FR_MAX_CONTENT_LENGTH_EXCEEDED',
            lookupPageOverflow: { table: 'index_transactions', afterId: 4, pageSize: 1000 }
        });
        const paged = sinon.stub(sync, 'syncLookupTablesPaged').callsFake(async source => {
            if(source === A) throw overflow;
            return true;
        });
        const halt = sinon.stub(sync, 'haltOnLookupPageTooLarge').resolves();
        const download = stubDownloads(sync, new Map());
        stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(paged.getCalls().map(c => c.args[0]), [A, B]);
        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [B]);
        assert.strictEqual(halt.called, false);
    });
}

function registerPathTests(){
    it('heals tail lookups from the peer on a failover pass', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        sinon.stub(sync, 'tracksVerifiedTip').returns(true);
        sync._truncatedDepth = 10;
        sync._verifiedTip = 90;
        const paged = sinon.stub(sync, 'syncLookupTablesPaged').callsFake(async source => {
            if(source === A) throw httpError(503);
            return true;
        });
        const download = stubDownloads(sync, new Map());
        stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.deepStrictEqual(paged.getCalls().map(c => c.args[0]), [A, B]);
        assert.deepStrictEqual(download.getCalls().map(c => c.args[0]), [B]);
        assert.strictEqual(sync.lastAppliedBlock, 150);
    });

    it('fails over on a snapshot body that does not parse', async function(){
        const sync = makeSync();
        sync._sourceLastReportedTip.set(1, 150);
        sinon.stub(axios, 'get').callsFake(async url => ({
            data: Buffer.from(url.startsWith(A) ? '{"block_heig' : '{"block_height":150}')
        }));
        const apply = stubApply(sync);

        await sync.runIncrementalCatchUp();

        assert.strictEqual(apply.firstCall.args[0], B);
        assert.strictEqual(sync.lastAppliedBlock, 150);
    });

    it('advances the replica through a live gap trigger when the primary refuses', async function(){
        const sync = makeSync();
        sync.lastAppliedBlock = 100;
        sync._sourceLastReportedTip.set(1, 150);
        stubDownloads(sync, new Map([[A, httpError(404)]]));
        stubApply(sync);

        await sync.incrementalCatchUp(sync.lastAppliedBlock + 1);

        assert.strictEqual(sync.lastAppliedBlock, 150);
    });
}

describe('ClientSync: catch-up source failover @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log'); sinon.stub(console, 'warn'); sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); });

    registerRefusalTests();
    registerBoundaryTests();
    registerOverflowFailoverTests();
    registerPathTests();
});
