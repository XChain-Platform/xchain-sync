// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const {
    assert, sinon, registerClientSyncHooks
} = require('./support');
const ClientApplier = require('../../../src/client/applier');
const indexLookups = require('../../../src/db/index_lookups');

let sync, db, applier, config;

function assignState(state){
    ({ sync, db, applier, config } = state);
}

function matchingTip(tip){
    const hashes = { ledger_hash: 'ledger', actions_hash: 'actions', contract_hash: 'contract' };
    db.getBlockHashRow.resolves(Object.assign({ block_index: tip, block_time: String(tip) }, hashes));
    return Object.assign({ block_height: String(tip) }, hashes);
}

async function testLiveFollowEpochCatchUp(){
        const clock = sinon.useFakeTimers();
        config.WS_STATUS_INTERVAL = 1000;
        sync.running = true;
        sync.lastAppliedBlock = 100;
        db.getLastBlock.resolves(100);
        sinon.stub(sync, 'connectWebSockets');
        sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);

        let finishDownload;
        const download = new Promise(resolve => { finishDownload = resolve; });
        sinon.stub(sync, 'downloadIncrementalCatchUp').returns(download);
        sync.beginLiveFollow();
        const committedEpoch = {
            epoch: 10, start_block: 91, end_block: 100, merkle_root: 'late-root', leaf_count: 10
        };

        await clock.tickAsync(1000);
        const catchUp = sync._catchUpInFlight;
        await clock.tickAsync(1000);
        assert.strictEqual(sync.downloadIncrementalCatchUp.callCount, 1,
            'a timer tick must not overlap the active catch-up');

        finishDownload({
            snapshotData: {
                schema_version: 1,
                block_height: 100,
                since_block: 100,
                tables: {
                    blocks: [{ block_index: 100 }],
                    actions: [{ action_index: 500 }],
                    merkle_epochs: [committedEpoch]
                }
            },
            skipLookups: false
        });
        await catchUp;

        assert.strictEqual(applier.applyMerkleEpochsRefresh.calledOnceWith(1, [committedEpoch]), true);
        assert.strictEqual(applier.applyPubkeyRefresh.called, false);
        assert.strictEqual(applier.applyFullDumpRefresh.called, false);
        assert.strictEqual(applier.applyIncrementalSnapshot.called, false,
            'the current block and action rows must not be replayed through the full apply');
        assert.strictEqual(sync.downloadIncrementalCatchUp.firstCall.args[1], 100,
            'an equal-tip refresh must be able to fetch a root committed after that tip');
        assert.strictEqual(sync.lastAppliedBlock, 100, 'no block gap was needed to fetch the epoch');

        await sync.stop();
        await clock.tickAsync(1000);
        assert.strictEqual(sync.downloadIncrementalCatchUp.callCount, 1,
            'stopping the client must cancel periodic catch-up');
}

async function testEqualTipRefreshRestoresMissingPubkey(){
    const stored = new Map([[26962, 'existing-key']]);
    const received = [
        { address_id: 26962, pubkey: 'changed-key' },
        { address_id: 26963, pubkey: 'missing-key' }
    ];
    db.getLastBlock.resolves(167287);
    applier.findMissingPubkeys.callsFake(async rows => rows.filter(row => !stored.has(row.address_id)));
    applier.applyPubkeyRefresh.callsFake(async (schemaVersion, rows) => {
        assert.strictEqual(schemaVersion, 1);
        for(const row of rows){
            if(!stored.has(row.address_id)) stored.set(row.address_id, row.pubkey);
        }
    });
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 167287,
            since_block: 167287,
            tables: {
                blocks: [{ block_index: 167287 }],
                actions: [{ action_index: 9001 }],
                pubkeys: received,
                events: [{ id: 12, event: 'REORG' }]
            }
        },
        skipLookups: false,
        tipHashes: matchingTip(167287)
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 167287, 167287, true);

    assert.strictEqual(result, null);
    assert.strictEqual(stored.get(26962), 'existing-key', 'an existing pubkey must stay unchanged');
    assert.strictEqual(stored.get(26963), 'missing-key', 'the missing pubkey must converge at the source tip');
    assert.deepStrictEqual(applier.applyPubkeyRefresh.firstCall.args[1],
        [{ address_id: 26963, pubkey: 'missing-key' }]);
    assert.strictEqual(applier.applyFullDumpRefresh.called, false);
    assert.strictEqual(applier.applyIncrementalSnapshot.called, false,
        'equal-tip block-range tables must not reach the applier');
}

async function testStaleEqualTipDumpSkipsApply(){
    db.getLastBlock.resolves(167288);
    applier.findMissingPubkeys.resolves([{ address_id: 26963, pubkey: 'missing-key' }]);
    const lock = sinon.spy(sync, 'withApplyLock');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 167287,
            since_block: 167287,
            tables: { pubkeys: [{ address_id: 26963, pubkey: 'missing-key' }] }
        },
        skipLookups: false,
        tipHashes: matchingTip(167287)
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 167287, 167287, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.findMissingPubkeys.calledOnce, true);
    assert.strictEqual(lock.calledOnce, true, 'the moved-tip verdict must come from the apply lock');
    assert.strictEqual(applier.applyPubkeyRefresh.called, false,
        'a dump downloaded for an old committed tip must not apply');
}

async function testNoMissingPubkeysSkipsApplyLock(){
    sync.running = true;
    db.getLastBlock.resolves(100);
    applier.findMissingPubkeys.resolves([]);
    const lock = sinon.spy(sync, 'withApplyLock');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { pubkeys: [{ address_id: 7, pubkey: 'known-key' }] }
        },
        skipLookups: false,
        tipHashes: matchingTip(100)
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

    assert.strictEqual(result, null);
    assert.strictEqual(lock.called, false, 'a complete pubkey set must not take the apply lock');
    assert.strictEqual(applier.findMissingPubkeys.calledOnce, true);
    assert.strictEqual(applier.applyPubkeyRefresh.called, false);
    assert.strictEqual(applier.applyFullDumpRefresh.called, false);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false);
    assert.strictEqual(applier.applyIncrementalSnapshot.called, false);
}

async function testReorgGenerationChangeSkipsApply(){
    db.getLastBlock.resolves(167287);
    applier.findMissingPubkeys.resolves([{ address_id: 26963, pubkey: 'missing-key' }]);
    sinon.stub(sync, 'downloadIncrementalCatchUp').callsFake(async () => {
        sync._reorgGeneration++;
        return {
            snapshotData: {
                schema_version: 1,
                block_height: 167287,
                since_block: 167287,
                tables: { pubkeys: [{ address_id: 26963, pubkey: 'missing-key' }] }
            },
            skipLookups: false,
            tipHashes: matchingTip(167287)
        };
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 167287, 167287, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.applyPubkeyRefresh.called, false,
        'a dump from the previous fork generation must not apply');
    assert.strictEqual(applier.applyFullDumpRefresh.called, false);
}

async function testReorgGenerationComesFromCursorGuard(){
    db.getLastBlock.callsFake(async () => {
        sync._reorgGeneration++;
        return 100;
    });
    sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);
    const pass = sinon.stub(sync, 'downloadIncrementalCatchUpPass').resolves(null);

    await sync.runIncrementalCatchUp(true, 'source');

    assert.strictEqual(pass.calledOnce, true);
    assert.strictEqual(pass.firstCall.args[4], 0,
        'the equal-tip pass must use the generation captured before the committed-tip read');
}

async function testEqualTipRefreshExcludesMutableAndLookupTables(){
    db.getLastBlock.resolves(100);
    const missing = [{ address_id: 9, pubkey: 'missing-key' }];
    applier.findMissingPubkeys.resolves(missing);
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: {
                pubkeys: missing,
                markets: [{ id: 1, tick1_id: 2, tick2_id: 3 }],
                attest_validator_stats: [{ validator_id: 4 }],
                events: [{ id: 5, event: 'REORG' }],
                index_addresses: [{ id: 9, address: 'address' }]
            }
        },
        skipLookups: false,
        tipHashes: matchingTip(100)
    });

    await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

    assert.strictEqual(applier.applyPubkeyRefresh.calledOnceWith(1, missing), true);
    assert.strictEqual(applier.applyFullDumpRefresh.called, false);
    assert.strictEqual(applier.applyIncrementalSnapshot.called, false);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false);
}

async function testPubkeyLookupFailureSkipsApplyWithoutHalt(){
    const rejection = new Error('pubkey lookup failed');
    const lookupDb = {
        doQuery: sinon.stub().callsFake(async (query, args, conn, opts) => {
            if(opts && opts.rethrow) throw rejection;
            return [];
        }),
        findPubkeysByAddressIds: indexLookups.findPubkeysByAddressIds
    };
    applier.findMissingPubkeys.callsFake(rows =>
        ClientApplier.prototype.findMissingPubkeys.call({ db: lookupDb }, rows));
    db.getLastBlock.resolves(100);
    sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);
    sinon.stub(sync, 'failOverCatchUp').resolves(false);
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { pubkeys: [{ address_id: 9, pubkey: 'missing-key' }] }
        },
        skipLookups: false,
        tipHashes: matchingTip(100)
    });

    await sync.runIncrementalCatchUp(true, 'source');

    assert.strictEqual(applier.applyPubkeyRefresh.called, false);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false);
    assert.strictEqual(sync._halted, null);
}

async function testFailedPubkeyRefreshRetriesWithoutHalt(){
    db.getLastBlock.resolves(100);
    const missing = [{ address_id: 9, pubkey: 'missing-key' }];
    const epoch = { epoch: 10, start_block: 91, end_block: 100,
        merkle_root: 'late-root', leaf_count: 10 };
    applier.findMissingPubkeys.resolves(missing);
    applier.applyPubkeyRefresh.onFirstCall().rejects(new Error('pubkey write failed'));
    applier.applyPubkeyRefresh.onSecondCall().resolves();
    sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);
    sinon.stub(sync, 'failOverCatchUp').resolves(false);
    const failureHandler = sinon.spy(sync, 'handleIncrementalCatchUpFailure');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { pubkeys: missing, merkle_epochs: [epoch] }
        },
        skipLookups: false,
        tipHashes: matchingTip(100)
    });

    await sync.runIncrementalCatchUp(true, 'source');

    assert.strictEqual(failureHandler.calledOnce, true);
    assert.strictEqual(sync._halted, null);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false,
        'a failed pubkey transaction must leave the existing epoch refresh for the retry');

    await sync.runIncrementalCatchUp(true, 'source');

    assert.strictEqual(applier.applyPubkeyRefresh.callCount, 2);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.calledOnceWith(1, [epoch]), true);
    assert.strictEqual(sync._halted, null);
}

describe('ClientSync live-follow merkle epoch catch-up', function(){
    registerClientSyncHooks(assignState);

    it('periodically catches up late epoch roots without a stream gap, overlap, or resume',
        testLiveFollowEpochCatchUp);
    it('restores a missing pubkey from a full dump while already at the source tip',
        testEqualTipRefreshRestoresMissingPubkey);
    it('skips an equal-tip full dump when the committed tip moved during download',
        testStaleEqualTipDumpSkipsApply);
    it('does no write or apply-lock work when the pubkey dump has no missing keys',
        testNoMissingPubkeysSkipsApplyLock);
    it('skips an equal-tip pubkey dump when the reorg generation changes during download',
        testReorgGenerationChangeSkipsApply);
    it('uses the cursor guard reorg generation captured before the committed-tip read',
        testReorgGenerationComesFromCursorGuard);
    it('does not touch attest rows, events, or lookup tables at the tip',
        testEqualTipRefreshExcludesMutableAndLookupTables);
    it('skips the equal-tip pubkey apply when the existence lookup fails',
        testPubkeyLookupFailureSkipsApplyWithoutHalt);
    it('retries a failed equal-tip pubkey refresh without halting',
        testFailedPubkeyRefreshRetriesWithoutHalt);
});
