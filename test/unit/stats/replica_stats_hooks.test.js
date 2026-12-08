'use strict';

// Copyright (c) 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

const assert = require('assert');
const fs = require('fs');
const sinon = require('sinon');
const proxyquire = require('proxyquire').noPreserveCache();
const { SCHEMA_VERSION } = require('../../../src/schema/version');

function position(events, name){
    const found = events.indexOf(name);
    assert.notStrictEqual(found, -1, name + ' was not recorded');
    return found;
}

let previousStatsMode;
let events;
let stats;
let ClientApplier;
let ClientSync;
let db;
let applier;

function useReplicaStatsHooks(){
    beforeEach(function(){
        previousStatsMode = process.env.SYNC_STATS_READ_MODEL;
        delete process.env.SYNC_STATS_READ_MODEL;
        events = [];
        stats = {
            refreshForBlock: sinon.stub().callsFake(async () => events.push('stats:block')),
            refreshRange: sinon.stub().callsFake(async () => events.push('stats:range')),
            refreshFromDump: sinon.stub().callsFake(async () => events.push('stats:dump')),
            restartAll: sinon.stub().callsFake(async () => events.push('stats:restart-all')),
            restartFamiliesReading: sinon.stub().callsFake(async () => events.push('stats:restart-table'))
        };
        const gate = {
            isStateCommitmentActive: () => false,
            isStateCommitmentActivationBlock: () => false
        };
        ClientApplier = proxyquire('../../../src/client/applier', {
            '../stats/engine.js': stats,
            '../consensus/gates/state_commitment_gate': gate
        });
        ClientSync = proxyquire('../../../src/client/sync', {
            '../stats/engine.js': stats
        });
        db = {
            dbType: 'indexer',
            beginTransaction: sinon.stub().callsFake(async () => events.push('begin')),
            commitTransaction: sinon.stub().callsFake(async () => events.push('commit')),
            rollbackTransaction: sinon.stub().callsFake(async () => events.push('rollback')),
            findStreamableTableNames: sinon.stub().resolves([]),
            deleteStateTreeRootsForChain: sinon.stub().resolves(),
            resetAutoIncrementToMax: sinon.stub().resolves(),
            getLastBlock: sinon.stub().resolves(20),
            deleteAllRows: sinon.stub().callsFake(async () => events.push('delete'))
        };
        const timer = { startTimer: () => 0, getTimer: () => '0ms' };
        applier = new ClientApplier(db, timer, 'bitcoin', 'regtest');
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });

    afterEach(function(){
        if(previousStatsMode === undefined) delete process.env.SYNC_STATS_READ_MODEL;
        else process.env.SYNC_STATS_READ_MODEL = previousStatsMode;
        sinon.restore();
    });
}

function prepareSnapshotApplier(){
    sinon.stub(applier, 'changedMerkleEpochRanges').resolves([]);
    sinon.stub(applier, 'insertSnapshotTables').callsFake(async () => events.push('insert'));
    sinon.stub(applier, 'maybeRederiveEscrow').resolves();
}

function repairSync(table, rows){
    const sync = Object.create(ClientSync.prototype);
    Object.assign(sync, {
        db,
        dbType: 'indexer',
        applier: { insertRows: sinon.stub().callsFake(async () => events.push('insert')) },
        lastAppliedBlock: 20,
        _halted: false,
        _reorgGeneration: 4,
        withApplyLock: async fn => fn(),
        liveVerifyPendingAtOrBelow: () => false
    });
    return sync.replaceReplicaStreamTable(table, rows, 20, 4);
}

describe('replica stats live block hooks', function(){
    useReplicaStatsHooks();

    it('refreshes a live block after commitment work and before commit', async function(){
        sinon.stub(applier, 'updateBlockStateCommitment').callsFake(async () => events.push('commitment'));

        await applier.applyBlockTransaction({ block_index: 12, data: {} });

        assert.ok(position(events, 'begin') < position(events, 'commitment'));
        assert.ok(position(events, 'commitment') < position(events, 'stats:block'));
        assert.ok(position(events, 'stats:block') < position(events, 'commit'));
        assert.deepStrictEqual(stats.refreshForBlock.firstCall.args,
            [db, 12, { coin: 'BTC', network: 'regtest' }]);
    });

    it('runs the stats engine for a database object without a Database prototype', async function(){
        sinon.stub(applier, 'updateBlockStateCommitment').resolves();

        await applier.applyBlockTransaction({ block_index: 12, data: {} });

        assert.strictEqual(stats.refreshForBlock.calledOnce, true);
        assert.strictEqual(stats.refreshForBlock.firstCall.args[0], db);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });
});

describe('replica stats catch-up hooks', function(){
    useReplicaStatsHooks();

    it('refreshes a catch-up range without recounting the re-delivered tip or restarting', async function(){
        prepareSnapshotApplier();
        let appliedBlock = 20;
        let deltaBlocks = 0;
        stats.refreshRange.callsFake(async (database, from, to) => {
            events.push('stats:range');
            const first = Math.max(Number(from), appliedBlock + 1);
            if(first <= Number(to)) deltaBlocks += Number(to) - first + 1;
            appliedBlock = Number(to);
        });
        const tables = { blocks: [{ block_index: 20 }] };

        await applier.applyIncrementalSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            since_block: 20,
            block_height: 20,
            tables
        });

        assert.strictEqual(deltaBlocks, 0);
        assert.ok(position(events, 'insert') < position(events, 'stats:range'));
        assert.ok(position(events, 'stats:range') < position(events, 'stats:dump'));
        assert.ok(position(events, 'stats:dump') < position(events, 'commit'));
        assert.deepStrictEqual(stats.refreshRange.firstCall.args, [
            db, 20, 20, { coin: 'BTC', network: 'regtest', asOfBlock: 20 }
        ]);
        assert.strictEqual(stats.restartAll.called, false);
        assert.strictEqual(stats.restartFamiliesReading.called, false);
    });

    it('does not run stats for an incremental lookup page without since_block', async function(){
        prepareSnapshotApplier();

        await applier.applyIncrementalSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            tables: { index_addresses: [{ id: 7, address: 'a' }] }
        });

        assert.strictEqual(stats.refreshRange.called, false);
        assert.strictEqual(stats.refreshFromDump.called, false);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });
});

describe('replica stats range validation', function(){
    useReplicaStatsHooks();

    it('falls back to since_block when an incremental fixture omits block_height', async function(){
        prepareSnapshotApplier();

        await applier.applyIncrementalSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            since_block: 20,
            tables: { blocks: [{ block_index: 20 }] }
        });

        assert.deepStrictEqual(stats.refreshRange.firstCall.args, [
            db, 20, 20, { coin: 'BTC', network: 'regtest', asOfBlock: 20 }
        ]);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });

    it('rejects negative, non-integer, and inverted incremental stats ranges', async function(){
        prepareSnapshotApplier();
        for(const [sinceBlock, blockHeight] of [[-1, 2], [1.5, 2], [3, 2]]){
            await assert.rejects(() => applier.applyIncrementalSnapshotUntracked({
                schema_version: SCHEMA_VERSION.indexer,
                since_block: sinceBlock,
                block_height: blockHeight,
                tables: { blocks: [] }
            }), /Invalid incremental stats range/);
        }

        assert.strictEqual(stats.refreshRange.called, false);
        assert.strictEqual(db.rollbackTransaction.callCount, 3);
        assert.strictEqual(db.commitTransaction.called, false);
    });
});

describe('replica stats snapshot replacement hooks', function(){
    useReplicaStatsHooks();

    it('passes full-dump market inputs to the range refresh inside the transaction', async function(){
        prepareSnapshotApplier();
        const tables = {
            markets: [{ id: 2 }],
            attest_validator_stats: [{ validator_id: 3 }]
        };

        await applier.applyIncrementalSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            since_block: 10,
            block_height: 20,
            tables
        });

        assert.strictEqual(stats.refreshFromDump.calledOnce, true);
        assert.strictEqual(stats.refreshFromDump.firstCall.args[1], tables);
        assert.ok(position(events, 'stats:range') < position(events, 'stats:dump'));
        assert.ok(position(events, 'stats:dump') < position(events, 'commit'));
    });

    it('restarts every family after a full snapshot replacement and before commit', async function(){
        sinon.stub(applier, 'fullSnapshotTables').returns({ payloadTables: [], tables: [] });
        sinon.stub(applier, 'resetPostSnapshotAutoIncrement').resolves();

        await applier.applyFullSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            tables: {}
        });

        assert.ok(position(events, 'begin') < position(events, 'stats:restart-all'));
        assert.ok(position(events, 'stats:restart-all') < position(events, 'commit'));
        assert.deepStrictEqual(stats.restartAll.firstCall.args, [db]);
    });

    it('restarts families reading a repaired stream table before commit', async function(){
        await repairSync('markets', [{ id: 2 }]);

        assert.ok(position(events, 'delete') < position(events, 'insert'));
        assert.ok(position(events, 'insert') < position(events, 'stats:restart-table'));
        assert.ok(position(events, 'stats:restart-table') < position(events, 'commit'));
        assert.deepStrictEqual(stats.restartFamiliesReading.firstCall.args, [db, 'markets']);
    });
});

describe('replica stats switch', function(){
    useReplicaStatsHooks();

    it('skips every replica hook when SYNC_STATS_READ_MODEL is off', async function(){
        process.env.SYNC_STATS_READ_MODEL = 'off';
        sinon.stub(applier, 'updateBlockStateCommitment').resolves();
        await applier.applyBlockTransaction({ block_index: 12, data: {} });

        prepareSnapshotApplier();
        await applier.applyIncrementalSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            since_block: 10,
            block_height: 20,
            tables: { markets: [] }
        });

        sinon.stub(applier, 'fullSnapshotTables').returns({ payloadTables: [], tables: [] });
        sinon.stub(applier, 'resetPostSnapshotAutoIncrement').resolves();
        await applier.applyFullSnapshotUntracked({
            schema_version: SCHEMA_VERSION.indexer,
            block_height: 20,
            tables: {}
        });
        await repairSync('markets', [{ id: 2 }]);

        for(const name of [
            'refreshForBlock', 'refreshRange', 'refreshFromDump',
            'restartAll', 'restartFamiliesReading'
        ]) assert.strictEqual(stats[name].called, false);
        const config = require('../../../src/config').getConfig();
        assert.strictEqual(config.SYNC_STATS_READ_MODEL, false);
    });

    it('documents the read model as enabled by default in client config', function(){
        assert.strictEqual(require('../../../src/config').getConfig().SYNC_STATS_READ_MODEL, true);
    });

    it('keeps the rollback stats switch behind the config accessor', function(){
        const source = fs.readFileSync(require.resolve('../../../src/client/rollback'), 'utf8');
        assert.strictEqual(source.includes('SYNC_STATS_READ_MODEL'), false);
        assert.strictEqual(source.includes('statsReadModelEnabledFromEnv()'), true);
    });
});
