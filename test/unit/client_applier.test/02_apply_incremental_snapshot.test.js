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
const sinon  = require('sinon');
const ClientApplier = require('../../../src/client/applier');
const Utility = require('../../../src/util');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const balanceHelpers = require('../../../src/db/balance_helpers');
const { withDbMixins } = require('../../helpers/db_mixins.js');

function createMockDb(){
    return withDbMixins({
        doQuery: sinon.stub().resolves([]),
        getBlockHashRow: sinon.stub().resolves(null),
        beginTransaction: sinon.stub().resolves(),
        commitTransaction: sinon.stub().resolves(),
        rollbackTransaction: sinon.stub().resolves(),
        truncateTable: sinon.stub().resolves()
    });
}

let applier, db, util;

function registerHooks(){
    beforeEach(function(){
        db = createMockDb();
        util = new Utility();
        applier = new ClientApplier(db, util);
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
    });

    afterEach(function(){
        sinon.restore();
    });
}

function registerIncrementalSnapshotCases1(){
    it('inserts rows without truncation', async function(){
        const snapshot = {
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            since_block: 10,
            tables: { blocks: [{ block_index: 11 }] }
        };
        await applier.applyIncrementalSnapshot(snapshot);
        assert.strictEqual(db.truncateTable.called, false);
        assert.strictEqual(db.beginTransaction.calledOnce, true);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });
    registerRecommittedEpochCase();
    it('skips null snapshot', async function(){
        await assert.rejects(() => applier.applyIncrementalSnapshot(null), /Malformed incremental snapshot/);
        assert.strictEqual(db.beginTransaction.called, false);
    });
    it('skips a snapshot without tables', async function(){
        await assert.rejects(() => applier.applyIncrementalSnapshot({ since_block: 1 }),
            /Malformed incremental snapshot/);
        assert.strictEqual(db.beginTransaction.called, false);
    });
    it('throws on a schema-version mismatch', async function(){
        await assert.rejects(
            () => applier.applyIncrementalSnapshot({ schema_version: 'wrong', tables: { t: [{ id: 1 }] } }),
            /Schema version mismatch/);
        assert.strictEqual(db.beginTransaction.called, false);
    });
    it('mirrors the anchor-reward winner collapses the catch-up window carried (reconcile-log rows at/above since_block)', async function(){
        db.dbType = 'indexer';
        await applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 961800,
            since_block: 961600,
            tables: { anchor_reward_reconcile_log: [{ id: 1, reward_type: 'anchor_BTC', round_reference: 961500,
                source_id: 7, signing_pubkey_id: 3, amount: '1.00000000', reward_block_index: 961500,
                reward_derive_block_index: 961700, block_index: 961700 }] }
        });
        const del = db.doQuery.getCalls().find(c => /^DELETE vr FROM validator_rewards vr JOIN anchor_reward_reconcile_log d/.test(c.args[0]));
        assert.ok(del, 'expected the loser-row delete mirror on the incremental path');
        assert.ok(/WHERE d\.block_index >= \?$/.test(del.args[0]));
        assert.deepStrictEqual(del.args[1], [961600]);
    });
    it('rebuilds balances when the catch-up touches credits/debits', async function(){
        db.dbType = 'indexer';
        const rb  = sinon.stub(balanceHelpers, 'rebuildBalances').resolves();
        await applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.indexer,
            since_block: 10,
            tables: { debits: [{ id: 1 }] }
        });
        assert.strictEqual(rb.calledOnce, true);
    });
}

function registerRecommittedEpochCase(){
    it('authoritatively refreshes recommitted epoch roots without carrying the source id', async function(){
        await applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            since_block: 10,
            tables: { merkle_epochs: [{ id: 91, epoch: 2, start_block: 10, end_block: 19,
                merkle_root: 'corrected', leaf_count: 10 }] }
        });
        const query = db.doQuery.getCalls().map(c => c.args[0])
            .find(sql => /^INSERT INTO `merkle_epochs`/.test(sql));
        assert.ok(query, 'the authoritative epoch set must use a plain INSERT upsert');
        assert.ok(query.includes('ON DUPLICATE KEY UPDATE'), 'a duplicate epoch must refresh its root');
        assert.ok(!query.includes('`id`'), 'the source-local surrogate id must not reach the replica');
        assert.ok(query.includes('`merkle_root` = VALUES(`merkle_root`)'));
        assert.ok(query.includes('`leaf_count` = VALUES(`leaf_count`)'));
    });
}

function registerIncrementalSnapshotRepairCases(){
    it('never derives sync_meta leaves from local blocks on an incremental indexer snapshot', async function(){
        db.dbType = 'indexer';
        await applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            since_block: 10,
            tables: { blocks: [{ block_index: 11 }] }
        });
        const derived = db.doQuery.getCalls().filter(c => /INTO sync_meta[\s\S]*FROM blocks/.test(c.args[0]));
        assert.deepStrictEqual(derived, [],
            'a source that was down records no leaves for those blocks, so the replica must not invent them');
    });
    it('writes no sync_meta leaves on decoder snapshots', async function(){
        db.dbType = 'decoder';
        await applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.decoder,
            block_height: 20,
            since_block: 10,
            tables: { blocks: [{ block_index: 11 }] }
        });
        assert.ok(!db.doQuery.getCalls().some(c => /INSERT IGNORE INTO sync_meta/.test(c.args[0])));
    });
}

function registerMalformedSnapshotCases(){
    it('refuses a snapshot whose tables is an array', async function(){
        await assert.rejects(
            () => applier.applyIncrementalSnapshot({ schema_version: SCHEMA_VERSION.indexer, since_block: 1, tables: [] }),
            /Malformed incremental snapshot/);
        assert.strictEqual(db.beginTransaction.called, false);
    });
}

function registerIncrementalSnapshotCases2(){
    it('rolls back on error', async function(){
        db.doQuery.rejects(new Error('inc fail'));
        // Carries block_index because `blocks` rows are now identified by it; a
        // bare {id} row is refused before any query runs, which would mask the
        // DB failure this case exists to check.
        await assert.rejects(() => applier.applyIncrementalSnapshot({
            schema_version: SCHEMA_VERSION.indexer, since_block: 1, tables: { blocks: [{ id: 1, block_index: 1 }] }
        }), { message: 'inc fail' });
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
    });
}

function registerPubkeyRefreshCases(){
    it('inserts equal-tip pubkey dumps without changing existing rows', async function(){
        const stored = new Map([[26963, 'existing-key']]);
        db.findPubkeysByAddressIds = sinon.stub().callsFake(async ids =>
            ids.filter(id => stored.has(id)).map(id => ({ address_id: id })));
        db.insertRowValues = sinon.stub().callsFake(
            async (table, columns, rowCount, args, useIgnore) => {
                assert.strictEqual(table, 'pubkeys');
                assert.strictEqual(useIgnore, true);
                for(let offset = 0; offset < args.length; offset += columns.length){
                    const row = Object.fromEntries(columns.map((column, i) => [column, args[offset + i]]));
                    if(!stored.has(row.address_id)) stored.set(row.address_id, row.pubkey);
                }
                return { affectedRows: rowCount };
            });

        const missing = await applier.findMissingPubkeys([
            { address_id: 26962, pubkey: 'missing-key' },
            { address_id: 26963, pubkey: 'changed-key' }
        ]);
        await applier.applyPubkeyRefresh(SCHEMA_VERSION.indexer, missing);

        assert.strictEqual(stored.get(26962), 'missing-key');
        assert.strictEqual(stored.get(26963), 'existing-key');
        assert.deepStrictEqual(missing, [{ address_id: 26962, pubkey: 'missing-key' }]);
        assert.strictEqual(db.beginTransaction.calledOnce, true);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
        assert.strictEqual(db.rollbackTransaction.called, false);
        assert.strictEqual(db.doQuery.getCalls().some(call => /^DELETE\b/.test(call.args[0])), false);
    });

    it('rolls back a failed insert so the next refresh can retry', async function(){
        const rows = [{ address_id: 7, pubkey: 'missing-key' }];
        db.insertRowValues = sinon.stub();
        db.insertRowValues.onFirstCall().rejects(new Error('pubkey insert failed'));
        db.insertRowValues.onSecondCall().resolves({ affectedRows: 1 });

        await assert.rejects(
            () => applier.applyPubkeyRefresh(SCHEMA_VERSION.indexer, rows),
            /pubkey insert failed/);
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
        assert.strictEqual(db.commitTransaction.called, false);

        await applier.applyPubkeyRefresh(SCHEMA_VERSION.indexer, rows);

        assert.strictEqual(db.beginTransaction.callCount, 2);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });
}

function registerMerkleEpochRefreshCases(){
    it('upserts only epoch rows and reports changed ranges', async function(){
        db.findMerkleEpochRoots = sinon.stub().resolves([{ epoch: 2, merkle_root: 'old' }]);
        const row = { id: 91, epoch: 2, start_block: 10, end_block: 19,
            merkle_root: 'corrected', leaf_count: 10 };

        const result = await applier.applyMerkleEpochsRefresh(SCHEMA_VERSION.indexer, [row]);
        const queries = db.doQuery.getCalls().map(call => call.args[0]);
        const insert = queries.find(sql => /^INSERT INTO `merkle_epochs`/.test(sql));

        assert.ok(insert && insert.includes('ON DUPLICATE KEY UPDATE'));
        assert.ok(!insert.includes('`id`'));
        assert.deepStrictEqual(result.changedMerkleEpochs,
            [{ epoch: 2, start_block: 10, end_block: 19 }]);
        assert.strictEqual(queries.some(sql => /state_tree_roots|smt_nodes|FROM credits|FROM debits/.test(sql)), false);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });

    it('checks schema before opening a transaction', async function(){
        await assert.rejects(() => applier.applyMerkleEpochsRefresh('wrong', [{ epoch: 2 }]),
            /Schema version mismatch/);
        assert.strictEqual(db.beginTransaction.called, false);
    });

    it('rolls back and rethrows an epoch insert failure', async function(){
        db.doQuery.rejects(new Error('epoch write failed'));
        await assert.rejects(
            () => applier.applyMerkleEpochsRefresh(SCHEMA_VERSION.indexer, [{ epoch: 2 }]),
            /epoch write failed/);
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
        assert.strictEqual(db.commitTransaction.called, false);
    });
}
function marketRow(id, tick1, tick2, lastUpdated, price){
    return { id, tick1_id: tick1, tick2_id: tick2, coin1_id: 4, coin2_id: 4,
        tick1_price: price, tick2_price: price, last_updated: lastUpdated };
}

function registerMarketsRefreshCases(){
    it('finds new and re-stamped markets rows and skips the ones held as sent', async function(){
        db.findMarketStampsByIds = sinon.stub().resolves([
            { id: 2, tick1_id: 0, tick2_id: 17, coin1_id: 4, coin2_id: 4, last_updated: 1797743739 },
            { id: 3, tick1_id: 0, tick2_id: 19, coin1_id: 4, coin2_id: 4, last_updated: 1797800000 }
        ]);
        const restamped = marketRow(2, 0, 17, 1797872417, '0.5');
        const held = marketRow(3, 0, 19, '1797800000', '0.25');
        const added = marketRow(9, 0, 42, 1797857620, '1');

        const changed = await applier.findChangedMarkets([restamped, held, added]);

        assert.deepStrictEqual(changed, [restamped, added]);
        assert.deepStrictEqual(db.findMarketStampsByIds.firstCall.args[0], ['2', '3', '9']);
    });

    it('reads nothing for an empty dump', async function(){
        db.findMarketStampsByIds = sinon.stub().resolves([]);
        assert.deepStrictEqual(await applier.findChangedMarkets([]), []);
        assert.strictEqual(db.findMarketStampsByIds.called, false);
    });

    it('upserts the changed rows and reconciles market stats from the whole dump', async function(){
        const statsEngine = require('../../../src/stats/engine.js');
        const refresh = sinon.stub(statsEngine, 'refreshFromDump').resolves();
        const changed = [marketRow(9, 0, 42, 1797857620, '1')];
        const dump = [marketRow(2, 0, 17, 1797872417, '0.5'), changed[0]];

        await applier.applyMarketsRefresh(SCHEMA_VERSION.indexer, changed, dump, 68202060);

        const inserts = db.doQuery.getCalls().map(call => call.args[0]).filter(sql => /^INSERT/.test(sql));
        assert.strictEqual(inserts.length, 1);
        assert.ok(/^INSERT INTO `markets`/.test(inserts[0]) && inserts[0].includes('ON DUPLICATE KEY UPDATE'));
        assert.strictEqual(refresh.calledOnce, true);
        assert.deepStrictEqual(refresh.firstCall.args[1], { markets: dump });
        assert.strictEqual(refresh.firstCall.args[2].asOfBlock, 68202060);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
        assert.strictEqual(db.rollbackTransaction.called, false);
    });

    it('checks schema before opening a transaction', async function(){
        await assert.rejects(() => applier.applyMarketsRefresh('wrong', [marketRow(9, 0, 42, 1, '1')], [], 1),
            /Schema version mismatch/);
        assert.strictEqual(db.beginTransaction.called, false);
    });

    it('rolls back a failed upsert so the next refresh can retry', async function(){
        db.doQuery.rejects(new Error('markets write failed'));
        await assert.rejects(
            () => applier.applyMarketsRefresh(SCHEMA_VERSION.indexer, [marketRow(9, 0, 42, 1, '1')], [], 1),
            /markets write failed/);
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
        assert.strictEqual(db.commitTransaction.called, false);
    });
}

describe('ClientApplier', function(){
    registerHooks();

    describe('applyIncrementalSnapshot', function(){
        registerIncrementalSnapshotCases1();
        registerMalformedSnapshotCases();
        registerIncrementalSnapshotRepairCases();
        registerIncrementalSnapshotCases2();
    });
    describe('applyPubkeyRefresh', registerPubkeyRefreshCases);
    describe('applyMerkleEpochsRefresh', registerMerkleEpochRefreshCases);
    describe('applyMarketsRefresh', registerMarketsRefreshCases);
});
