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
    assert, sinon, axios, ClientSync, registerClientSyncHooks
} = require('./client_sync.test/support');
const ClientApplier = require('../../src/client/applier');
const Utility = require('../../src/util');

let sync, db, applier, config;

function assignState(state){
    ({ sync, db, applier, config } = state);
}

function changedEpoch(start_block, end_block){
    return { epoch: 1, start_block, end_block };
}

function currentTipSnapshot(){
    return {
        schema_version: 1,
        block_height: 100,
        since_block: 100,
        tables: { merkle_epochs: [{ epoch: 1, start_block: 1, end_block: 100,
            merkle_root: 'replacement-root', leaf_count: 99 }] }
    };
}

describe('ClientSync source-authoritative sync_meta repair', function(){
    registerClientSyncHooks(assignState);

    it('does not invent a leaf the source did not record', async function(){
        const detector = new ClientApplier({
            findMerkleEpochRoots: sinon.stub().resolves([{ epoch: 1, merkle_root: 'old-root' }])
        }, new Utility());
        const changedMerkleEpochs = await detector.changedMerkleEpochRanges(
            currentTipSnapshot().tables.merkle_epochs);
        assert.deepStrictEqual(changedMerkleEpochs, [changedEpoch(1, 100)]);

        db.getLastBlock.resolves(100);
        applier.replaceSyncMetaRange = sinon.stub().resolves();
        changedMerkleEpochs[0].start_block = 91;
        applier.applyMerkleEpochsRefresh.resolves({ changedMerkleEpochs });
        sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
            snapshotData: currentTipSnapshot(), skipLookups: false
        });
        const get = sinon.stub(axios, 'get');
        get.onFirstCall().resolves({ data: {
            rows: [{ block_index: 91, ledger_hash: 'l91', actions_hash: 'a91', contract_hash: 'c91' }],
            next_cursor: 93
        } });
        get.onSecondCall().resolves({ data: {
            rows: [{ block_index: 93, ledger_hash: 'l93', actions_hash: 'a93', contract_hash: 'c93' }],
            next_cursor: null
        } });

        await sync.downloadIncrementalCatchUpPass('http://source1:3006', 100, 100, true);

        assert.strictEqual(applier.replaceSyncMetaRange.callCount, 1);
        assert.strictEqual(get.callCount, 2);
        assert.match(get.secondCall.args[0], /[?&]from=93(?:&|$)/);
        const [from, to, rows] = applier.replaceSyncMetaRange.firstCall.args;
        assert.deepStrictEqual([from, to], [91, 100]);
        assert.deepStrictEqual(rows.map(row => row.block_index), [91, 93]);
        assert.ok(!rows.some(row => row.block_index === 92));
    });
});

describe('ClientSync sync_meta repair retention floor', function(){
    registerClientSyncHooks(assignState);

    it('skips rows below the armed client retention floor', async function(){
        config.SYNC_MODE = 'client';
        config.REPLICA_DB_READONLY = false;
        config.SYNC_META_RETENTION_BLOCKS = 10;
        db.getLastBlock.resolves(100);
        applier.replaceSyncMetaRange = sinon.stub().resolves();
        applier.applyMerkleEpochsRefresh.resolves({
            changedMerkleEpochs: [changedEpoch(1, 100)]
        });
        sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
            snapshotData: currentTipSnapshot(), skipLookups: false
        });
        const get = sinon.stub(axios, 'get').resolves({ data: {
            rows: [{ block_index: 91, ledger_hash: 'l91', actions_hash: 'a91', contract_hash: 'c91' }],
            next_cursor: null
        } });

        await sync.downloadIncrementalCatchUpPass('http://source1:3006', 100, 100, true);

        assert.match(get.firstCall.args[0], /[?&]from=91(?:&|$)/);
        assert.ok(!get.firstCall.args[0].includes('from=1&'));
        assert.deepStrictEqual(applier.replaceSyncMetaRange.firstCall.args.slice(0, 2), [91, 100]);
        assert.ok(applier.replaceSyncMetaRange.firstCall.args[2].every(row => row.block_index >= 91));
    });
});

const PENDING_KEY = 'sync_meta_repair_pending:indexer';
let rollback, hashVerifier, util, store;

function assignRepairState(state){
    assignState(state);
    ({ rollback, hashVerifier, util } = state);
    store = new Map();
    db.getSyncState = sinon.stub().callsFake(async k => (store.has(k) ? store.get(k) : null));
    db.setSyncState = sinon.stub().callsFake(async (k, v) => { store.set(k, v); return true; });
    db.deleteSyncState = sinon.stub().callsFake(async k => { store.delete(k); return true; });
    applier.replaceSyncMetaRange = sinon.stub().resolves();
}

function page(block){
    return { data: {
        rows: [{ block_index: block, ledger_hash: 'l' + block, actions_hash: 'a' + block, contract_hash: 'c' + block }],
        next_cursor: null
    } };
}

function halt(){
    return { blockIndex: 100, reason: 'test-halt', mismatches: [], sources: [], at: null };
}

function storedRanges(){
    return store.has(PENDING_KEY) ? JSON.parse(store.get(PENDING_KEY)) : [];
}

function refreshWith(target, changedMerkleEpochs){
    db.getLastBlock.resolves(100);
    applier.applyMerkleEpochsRefresh.resolves({ changedMerkleEpochs });
    sinon.stub(target, 'downloadIncrementalCatchUp').resolves({
        snapshotData: currentTipSnapshot(), skipLookups: false
    });
}

function appliedResult(changedMerkleEpochs){
    return { status: 'applied', reorgGeneration: sync._reorgGeneration, changedMerkleEpochs };
}

describe('ClientSync sync_meta repair under a halt', function(){
    registerClientSyncHooks(assignRepairState);

    it('writes nothing when a halt lands during the download and keeps the range durably pending', async function(){
        refreshWith(sync, [changedEpoch(91, 100)]);
        sinon.stub(axios, 'get').callsFake(async () => { sync._halted = halt(); return page(91); });

        await sync.downloadIncrementalCatchUpPass('http://source1:3006', 100, 100, true);

        assert.strictEqual(applier.replaceSyncMetaRange.callCount, 0);
        assert.deepStrictEqual(storedRanges(), [{ start_block: 91, end_block: 100 }]);
        assert.notStrictEqual(sync._catchUpPending, true);

        // A fresh client over the same store, after the halt clears, repairs it with no changed epochs.
        const fresh = new ClientSync('bitcoin', 'mainnet', db, applier, rollback, hashVerifier, config, util);
        try {
            refreshWith(fresh, []);
            axios.get.resetBehavior();
            axios.get.resolves(page(91));
            await fresh.downloadIncrementalCatchUpPass('http://source1:3006', 100, 100, true);
            assert.strictEqual(applier.replaceSyncMetaRange.callCount, 1);
            assert.deepStrictEqual(applier.replaceSyncMetaRange.firstCall.args.slice(0, 2), [91, 100]);
            assert.strictEqual(store.has(PENDING_KEY), false);
        } finally {
            await fresh.stop();
        }
    });

    it('stops at a halt raised between ranges and keeps only the unwritten range pending', async function(){
        sinon.stub(axios, 'get').callsFake(async url => page(Number(/from=(\d+)/.exec(url)[1])));
        applier.replaceSyncMetaRange.callsFake(async () => { sync._halted = halt(); });

        const stopped = await sync.repairChangedSyncMetaAfterCatchUp('http://source1:3006',
            appliedResult([changedEpoch(81, 90), changedEpoch(91, 100)]), 100);

        assert.strictEqual(stopped, true);
        assert.strictEqual(applier.replaceSyncMetaRange.callCount, 1);
        assert.deepStrictEqual(storedRanges(), [{ start_block: 91, end_block: 100 }]);
        assert.notStrictEqual(sync._catchUpPending, true);
    });
});

describe('ClientSync sync_meta repair pending record placement', function(){
    registerClientSyncHooks(assignRepairState);

    it('writes the pending record only while holding the apply lock', async function(){
        let held = 0;
        const lock = sync.withApplyLock.bind(sync);
        sinon.stub(sync, 'withApplyLock').callsFake(async work => {
            held++;
            try { return await lock(work); } finally { held--; }
        });
        const depths = [];
        db.setSyncState.callsFake(async (k, v) => { depths.push(held); store.set(k, v); return true; });
        sinon.stub(axios, 'get').callsFake(async url => page(Number(/from=(\d+)/.exec(url)[1])));

        await sync.repairChangedSyncMetaAfterCatchUp('http://source1:3006',
            appliedResult([changedEpoch(81, 90), changedEpoch(91, 100)]), 100);

        assert.ok(depths.length >= 1);
        assert.ok(depths.every(depth => depth > 0), 'pending record written outside the apply lock: ' + depths);
        assert.strictEqual(store.has(PENDING_KEY), false);
    });
});

describe('ClientSync sync_meta repair under a strict hold or reorg', function(){
    registerClientSyncHooks(assignRepairState);

    it('keeps the pending range when the source page fails', async function(){
        const failure = new Error('source read failed');
        sinon.stub(axios, 'get').rejects(failure);

        await assert.rejects(
            sync.repairChangedSyncMetaAfterCatchUp('http://source1:3006',
                appliedResult([changedEpoch(91, 100)]), 100),
            error => error === failure
        );

        assert.strictEqual(applier.replaceSyncMetaRange.called, false);
        assert.deepStrictEqual(storedRanges(), [{ start_block: 91, end_block: 100 }]);
    });

    it('defers the write under a strict hold raised during the download without stopping the pass', async function(){
        sinon.stub(axios, 'get').callsFake(async () => { sync._strictConfirmPending.add(95); return page(91); });

        const stopped = await sync.repairChangedSyncMetaAfterCatchUp('http://source1:3006',
            appliedResult([changedEpoch(91, 100)]), 100);

        assert.strictEqual(stopped, false);
        assert.strictEqual(applier.replaceSyncMetaRange.callCount, 0);
        assert.deepStrictEqual(storedRanges(), [{ start_block: 91, end_block: 100 }]);
    });

    it('writes nothing after a reorg generation change and keeps the range for the re-run', async function(){
        sinon.stub(axios, 'get').callsFake(async () => { sync._reorgGeneration++; return page(91); });

        const stopped = await sync.repairChangedSyncMetaAfterCatchUp('http://source1:3006',
            appliedResult([changedEpoch(91, 100)]), 100);

        assert.strictEqual(stopped, true);
        assert.strictEqual(sync._catchUpPending, true);
        assert.strictEqual(applier.replaceSyncMetaRange.callCount, 0);
        assert.deepStrictEqual(storedRanges(), [{ start_block: 91, end_block: 100 }]);
    });
});
