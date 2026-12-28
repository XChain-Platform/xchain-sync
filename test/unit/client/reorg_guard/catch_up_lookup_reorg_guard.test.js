// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('assert');
const sinon = require('sinon');
const ClientSync = require('../../../../src/client/sync');
const replicatedTables = require('../../../../src/schema/replicated_tables');

function makeLookupSync(){
    const sync = Object.create(ClientSync.prototype);
    Object.assign(sync, {
        _halted: null,
        _reorgGeneration: 0,
        dbType: 'indexer',
        lastAppliedBlock: 10,
        config: { LOOKUP_PAGE_SIZE: 10, SNAPSHOT_MAX_CONTENT: 1024 },
        db: { getMaxColumnValue: sinon.stub().resolves([{ m: 0 }]) },
        applier: { applyIncrementalSnapshot: sinon.stub().resolves() }
    });
    return sync;
}

describe('ClientSync catch-up lookup paging across reorgs @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        sinon.stub(console, 'warn');
    });
    afterEach(function(){ sinon.restore(); });

    it('refuses a lookup page after the catch-up window generation was replaced', async function(){
        const sync = Object.create(ClientSync.prototype);
        sync['_reorgGeneration'] = 2;
        sync.applier = { applyIncrementalSnapshot: sinon.stub().resolves() };

        const applied = await sync.applyLookupPage('index_addresses', [{ id: 7 }], 1, false,
            { reorgGeneration: 1 });

        assert.strictEqual(applied, false);
        assert.strictEqual(sync.applier.applyIncrementalSnapshot.called, false);
    });
});

describe('ClientSync catch-up lookup paging across reorgs @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        sinon.stub(console, 'warn');
    });
    afterEach(function(){ sinon.restore(); });

    it('refuses a halted lookup page with or without a generation guard @regression', async function(){
        const sync = makeLookupSync();
        sync._halted = { reason: 'test' };

        for(const guard of [undefined, { reorgGeneration: 0 }]){
            const applied = await sync.applyLookupPage(
                'index_addresses', [{ id: 7 }], 1, false, guard);
            assert.strictEqual(applied, false);
        }
        assert.strictEqual(sync.applier.applyIncrementalSnapshot.called, false);
    });

    it('refuses a page when a halt lands during its fetch @regression', async function(){
        const sync = makeLookupSync();
        sinon.stub(replicatedTables, 'getTopology').returns({ index: ['index_addresses'] });
        const fetch = sinon.stub(sync, 'fetchLookupPage');
        fetch.onFirstCall().resolves({});
        fetch.onSecondCall().callsFake(async () => {
            sync._halted = { reason: 'test' };
            return {};
        });
        sinon.stub(sync, 'parseLookupPage')
            .onFirstCall().returns({ rows: [{ id: 1 }], has_more: true, max_id: 1 })
            .onSecondCall().returns({ rows: [{ id: 2 }], has_more: false, max_id: 2 });

        assert.strictEqual(await sync.syncLookupTablesPaged('source'), false);
        assert.strictEqual(fetch.callCount, 2);
        assert.strictEqual(sync.applier.applyIncrementalSnapshot.callCount, 1);
    });
});

describe('ClientSync catch-up lookup paging across reorgs @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        sinon.stub(console, 'warn');
    });
    afterEach(function(){ sinon.restore(); });

    it('stops fetching when a halt lands during an apply @regression', async function(){
        const sync = makeLookupSync();
        sinon.stub(replicatedTables, 'getTopology').returns({ index: ['index_addresses'] });
        const fetch = sinon.stub(sync, 'fetchLookupPage').resolves({});
        sinon.stub(sync, 'parseLookupPage').returns(
            { rows: [{ id: 1 }], has_more: true, max_id: 1 });
        sync.applier.applyIncrementalSnapshot.callsFake(async () => {
            sync._halted = { reason: 'test' };
        });

        assert.strictEqual(await sync.syncLookupTablesPaged('source'), false);
        assert.strictEqual(fetch.callCount, 1);
        assert.strictEqual(sync.applier.applyIncrementalSnapshot.callCount, 1);
    });

    it('reports a halt instead of a moved lookup heal @regression', async function(){
        const sync = makeLookupSync();
        sync._truncatedDepth = 1;
        sync._verifiedTip = 5;
        sync.tracksVerifiedTip = sinon.stub().returns(true);
        sync.syncLookupTablesPaged = sinon.stub().callsFake(async () => {
            sync._halted = { reason: 'test' };
            return false;
        });

        assert.strictEqual(await sync.healTailLookupsBeforeWalk('source', 10), 'halted');
    });
});

describe('ClientSync catch-up lookup paging across reorgs @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        sinon.stub(console, 'warn');
    });
    afterEach(function(){ sinon.restore(); });

    it('does not restore the stale window tip when a reorg lands after paging', async function(){
        const sync = Object.create(ClientSync.prototype);
        Object.assign(sync, {
            lastAppliedBlock: 100,
            _reorgGeneration: 0,
            _catchUpPending: false,
            _catchUpTipMoved: false,
            _upsertDupKeyTarget: null,
            db: { getLastBlock: sinon.stub().resolves(99) }
        });
        sync.incrementalCatchUpBlocked = sinon.stub().returns(false);
        sync.checkTrainActivation = sinon.stub().resolves(false);
        sync.rewindIfCatchUpForked = sinon.stub().resolves(false);
        sync.applyIncrementalCatchUpUnderLock = sinon.stub().resolves({
            status: 'applied', reorgGeneration: 0
        });
        sync.syncLookupTablesPaged = sinon.stub().callsFake(async (source, opts, guard) => {
            assert.deepStrictEqual(opts, { tip: 105 });
            assert.deepStrictEqual(guard, { reorgGeneration: 0 });
            sync['_reorgGeneration'] = 1;
            return true;
        });
        sync.refreshTipHashes = sinon.stub().resolves();

        const stopped = await sync.applyIncrementalCatchUpSnapshot('http://source',
            { block_height: 105, tables: {} }, 101, 100, true);

        assert.strictEqual(stopped, true);
        assert.strictEqual(sync.lastAppliedBlock, 100);
        assert.strictEqual(sync['_catchUpPending'], true);
        assert.strictEqual(sync['_catchUpTipMoved'], true);
        assert.strictEqual(sync.refreshTipHashes.called, false);
        assert.strictEqual(sync.db.getLastBlock.called, false,
            'generation mismatch stops before a stale tip can be finalized');
    });
});
