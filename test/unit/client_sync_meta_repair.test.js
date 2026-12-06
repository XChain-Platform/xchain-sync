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
    assert, sinon, axios, registerClientSyncHooks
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
