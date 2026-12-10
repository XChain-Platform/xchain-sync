// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const { strict: assert } = require('assert');
const { fakeReplicaDb, CLIENT_MARKER } = require('./helpers/fake_replica_db');
const replicaReset = require('../../../src/schema/replica_reset');
const resetCli = require('../../../bin/reset-replica');

const { resetReplicaDatabase } = replicaReset;

const cliConfig = {
    REPLICA_DB_HOST: 'replica',
    REPLICA_DB_PORT: 3306,
    REPLICA_DB_USER: 'user',
    REPLICA_DB_PASS: 'pass',
    HUB_API_HOST: 'hub',
};

function replicaRows(){
    return { blocks: 4, actions: 12, sync_state: 3, sync_halt: 1, icons: 9 };
}

function assertUntouched(db){
    assert.equal(db.deleteAllRows.callCount, 0);
    assert.equal(db.beginTransaction.callCount, 0);
    assert.equal(db.rows.blocks, 4);
}

describe('replica reset refuses a target this sync client does not write', function(){
    it('refuses a database with no sync_state table and never creates one', async function(){
        const db = fakeReplicaDb('indexer', { blocks: 4, actions: 12 });
        await assert.rejects(resetReplicaDatabase(db, { yes: true }), /no sync_state table/);
        assertUntouched(db);
        assert.equal(db.getSyncState.callCount, 0);
        assert.equal(db.holdWriterLock.callCount, 0);
    });

    it('refuses a source database whose sync_state carries no client writer marker', async function(){
        const db = fakeReplicaDb('indexer', replicaRows(), { marker: null });
        await assert.rejects(resetReplicaDatabase(db, { yes: true }), /no sync client writer marker/);
        assertUntouched(db);
        assert.equal(db.rows.sync_state, 3);
    });

    it('refuses a marker copied from another server, as a binlog replica would carry it', async function(){
        const db = fakeReplicaDb('indexer', replicaRows(), { marker: CLIENT_MARKER, serverId: '9' });
        await assert.rejects(resetReplicaDatabase(db, { yes: true }), /writer marker from another server/);
        assertUntouched(db);
    });
});

describe('replica reset refuses a running sync process', function(){
    it('refuses while another session holds the replica writer lock', async function(){
        const db = fakeReplicaDb('indexer', replicaRows(), { lockHeldElsewhere: true });
        await assert.rejects(resetReplicaDatabase(db, { yes: true }), /writer lock/);
        assertUntouched(db);
    });

    it('holds the writer lock through commit and puts the marker back in the same transaction', async function(){
        const db = fakeReplicaDb('indexer', replicaRows());
        const result = await resetReplicaDatabase(db, { yes: true });
        assert.equal(result.deleted, true);
        assert.equal(db.holdWriterLock.firstCall.args[0], replicaReset.writerLockName('btc_mainnet'));
        assert.equal(db.holdWriterLock.firstCall.args[1], replicaReset.WRITER_LOCK_KEEPALIVE_MS);
        assert.equal(db.events[0], 'lock');
        assert.equal(db.events[1], 'begin');
        const marker = db.events.indexOf('marker:in-transaction');
        assert.ok(marker > db.events.indexOf('delete:sync_state'), db.events.join(','));
        assert.deepEqual(db.events.slice(marker + 1), ['commit', 'unlock']);
        assert.equal(db.state.marker, CLIENT_MARKER);
        assert.equal(db.rows.icons, 9);
    });

    it('releases the writer lock when a delete fails', async function(){
        const db = fakeReplicaDb('indexer', replicaRows());
        db.deleteAllRows.callsFake(async () => { throw new Error('lock wait timeout'); });
        await assert.rejects(resetReplicaDatabase(db, { yes: true }), /lock wait timeout/);
        assert.deepEqual(db.events, ['lock', 'begin', 'rollback', 'unlock']);
    });
});

const configs = [
    { coin: 'bitcoin', network: 'mainnet', dbType: 'indexer', db_name: 'btc_mainnet' },
    { coin: 'litecoin', network: 'mainnet', dbType: 'indexer', db_name: 'ltc_mainnet' },
];

describe('replica reset command guards every selected database first', function(){
    it('refuses every database before deleting any when one is refused', async function(){
        const btc = fakeReplicaDb('indexer', replicaRows(), { dbName: 'btc_mainnet' });
        const ltc = fakeReplicaDb('indexer', replicaRows(), { dbName: 'ltc_mainnet', lockHeldElsewhere: true });
        const byName = { btc_mainnet: btc, ltc_mainnet: ltc };
        await assert.rejects(resetCli.main(['--network', 'mainnet', '--yes'], {
            config: cliConfig,
            configs,
            makeDatabase: cfg => byName[cfg.db_name],
            write: () => {},
        }), /ltc_mainnet/);
        assertUntouched(btc);
        assertUntouched(ltc);
        assert.equal(btc.close.callCount, 1);
        assert.equal(ltc.close.callCount, 1);
    });

    it('takes every writer lock before the first delete, so a lock lost to a starting client refuses all', async function(){
        const btc = fakeReplicaDb('indexer', replicaRows(), { dbName: 'btc_mainnet' });
        const ltc = fakeReplicaDb('indexer', replicaRows(), { dbName: 'ltc_mainnet' });
        ltc.holdWriterLock.callsFake(async () => false);
        const byName = { btc_mainnet: btc, ltc_mainnet: ltc };
        await assert.rejects(resetCli.main(['--network', 'mainnet', '--yes'], {
            config: cliConfig,
            configs,
            makeDatabase: cfg => byName[cfg.db_name],
            write: () => {},
        }), /nothing was deleted.*ltc_mainnet/);
        assertUntouched(btc);
        assertUntouched(ltc);
        assert.deepEqual(btc.events, ['lock', 'unlock']);
    });
});

describe('replica reset command on one sync-maintained replica', function(){
    it('resets a sync-maintained replica that a server-mode config names', async function(){
        const db = fakeReplicaDb('indexer', replicaRows());
        await resetCli.main(['--network', 'mainnet', '--chain', 'BTC', '--yes'], {
            config: Object.assign({ SYNC_MODE: 'server' }, cliConfig),
            configs: configs.slice(0, 1),
            makeDatabase: () => db,
            write: () => {},
        });
        assert.equal(db.rows.blocks, 0);
        assert.equal(db.state.marker, CLIENT_MARKER);
    });

    it('dry run names the refusal without taking the writer lock', async function(){
        const db = fakeReplicaDb('indexer', replicaRows(), { marker: null });
        const output = [];
        await resetCli.main(['--network', 'mainnet', '--chain', 'BTC'], {
            config: cliConfig,
            configs: configs.slice(0, 1),
            makeDatabase: () => db,
            write: line => output.push(line),
        });
        assert.ok(output.some(line => /--yes would refuse: .*no sync client writer marker/.test(line)), output.join('\n'));
        assert.equal(db.holdWriterLock.callCount, 0);
        assertUntouched(db);
    });
});

describe('replica writer lock name', function(){
    it('names the database and stays within the 64-character lock limit', function(){
        assert.equal(replicaReset.writerLockName('btc_mainnet'), 'xchain-sync:writer:btc_mainnet');
        const long = 'x'.repeat(80);
        const name = replicaReset.writerLockName(long);
        assert.ok(name.length <= 64, String(name.length));
        assert.notEqual(name, replicaReset.writerLockName(long + 'y'));
    });
});
