// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const { strict: assert } = require('assert');
const { fakeReplicaDb } = require('./helpers/fake_replica_db');
const {
    resettableTableNames,
    resetReplicaDatabase,
} = require('../../../src/schema/replica_reset');
const resetCli = require('../../../bin/reset-replica');

function fakeDb(dbType, initial){
    return fakeReplicaDb(dbType, initial);
}

const cliConfig = {
    REPLICA_DB_HOST: 'replica',
    REPLICA_DB_PORT: 3306,
    REPLICA_DB_USER: 'user',
    REPLICA_DB_PASS: 'pass',
    HUB_API_HOST: 'hub',
};

describe('replica reset arguments', function(){
    it('requires --network', function(){
        assert.throws(() => resetCli.parseArgs([]), /--network is required/);
    });

    it('fails fast with an actionable list of missing database configuration', async function(){
        await assert.rejects(
            resetCli.main(['--network', 'mainnet'], {
                config: { HUB_API_HOST: 'hub' },
                configs: [],
                write: () => {},
            }),
            error => /Set:/.test(error.message) &&
                /REPLICA_DB_HOST/.test(error.message) &&
                /REPLICA_DB_USER/.test(error.message) &&
                /REPLICA_DB_PASS/.test(error.message)
        );
    });

});

describe('replica reset dry run and clear', function(){
    it('dry run prints counts and deletes nothing', async function(){
        const db = fakeDb('indexer', { blocks: 4, actions: 12, sync_state: 2, icons: 9 });
        const output = [];
        await resetCli.main(['--network', 'mainnet', '--chain', 'BTC'], {
            config: cliConfig,
            configs: [{ coin: 'bitcoin', network: 'mainnet', dbType: 'indexer', db_name: 'btc_mainnet' }],
            makeDatabase: () => db,
            write: line => output.push(line),
        });
        assert.equal(db.deleteAllRows.callCount, 0);
        assert.equal(db.beginTransaction.callCount, 0);
        assert.ok(output.includes('  blocks: 4'));
        assert.ok(output.includes('  actions: 12'));
        assert.ok(output.some(line => line.includes('dry run: no rows deleted')));
        assert.equal(db.rows.icons, 9);
    });

    it('--yes clears only sync-managed rows and leaves the stored tip empty', async function(){
        const db = fakeDb('indexer', {
            blocks: 4,
            actions: 12,
            sync_state: 3,
            sync_halt: 1,
            state_tree_roots: 2,
            icons: 9,
            state_checkpoints: 7,
            schema_migrations: 5,
        });
        const result = await resetReplicaDatabase(db, { yes: true });
        assert.equal(result.deleted, true);
        assert.equal(db.beginTransaction.callCount, 1);
        assert.equal(db.commitTransaction.callCount, 1);
        assert.equal(await db.getLastBlock(), null);
        assert.equal(db.rows.sync_state, 0);
        assert.equal(db.rows.sync_halt, 0);
        assert.equal(db.rows.state_tree_roots, 0);
        assert.equal(db.rows.icons, 9);
        assert.equal(db.rows.state_checkpoints, 7);
        assert.equal(db.rows.schema_migrations, 5);
    });

});

describe('replica reset scope', function(){
    it('selects only the named network and chain', async function(){
        const target = fakeDb('decoder', { blocks: 2, transactions: 3, sync_halt: 1, sync_state: 1 });
        const otherNetwork = fakeDb('decoder', { blocks: 8, transactions: 9, sync_halt: 1, sync_state: 1 });
        const otherChain = fakeDb('decoder', { blocks: 6, transactions: 7, sync_halt: 1, sync_state: 1 });
        const byName = { btc_mainnet: target, btc_testnet: otherNetwork, ltc_mainnet: otherChain };
        const configs = [
            { coin: 'bitcoin', network: 'mainnet', dbType: 'decoder', db_name: 'btc_mainnet' },
            { coin: 'bitcoin', network: 'testnet', dbType: 'decoder', db_name: 'btc_testnet' },
            { coin: 'litecoin', network: 'mainnet', dbType: 'decoder', db_name: 'ltc_mainnet' },
        ];
        await resetCli.main(['--network', 'mainnet', '--chain', 'BTC', '--yes'], {
            config: cliConfig,
            configs,
            makeDatabase: cfg => byName[cfg.db_name],
            write: () => {},
        });
        assert.equal(target.rows.blocks, 0);
        assert.equal(otherNetwork.rows.blocks, 8);
        assert.equal(otherChain.rows.blocks, 6);
        assert.equal(otherNetwork.close.callCount, 0);
        assert.equal(otherChain.close.callCount, 0);
    });

    it('derives both indexer and decoder tables from the replication registries', function(){
        const indexer = new Set(resettableTableNames('indexer'));
        const decoder = new Set(resettableTableNames('decoder'));
        for(const table of ['blocks', 'actions', 'index_transactions', 'merkle_epochs',
            'state_tree_roots', 'sync_state', 'sync_halt']) assert.ok(indexer.has(table), table);
        for(const table of ['blocks', 'transactions', 'transaction_outputs', 'dispensers',
            'sync_state', 'sync_halt']) assert.ok(decoder.has(table), table);
        for(const table of ['icons', 'state_checkpoints', 'schema_migrations'])
            assert.ok(!indexer.has(table), table);
    });
});
