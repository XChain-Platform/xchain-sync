// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const { strict: assert } = require('assert');
const sinon = require('sinon');
const proxyquire = require('proxyquire').noCallThru();
const { writerLockName } = require('../../../src/schema/replica_reset');

const mariadbStub = {
    createPool: sinon.stub().returns({ getConnection: sinon.stub(), end: sinon.stub().resolves() }),
    createConnection: sinon.stub(),
};
const Database = proxyquire('../../../src/db', { mariadb: mariadbStub });
const SyncService = proxyquire('../../../src/sync_service', { './db': Database });

const cfg = {
    coin: 'bitcoin', network: 'mainnet', dbType: 'indexer',
    db_host: 'src', db_port: 3306, db_name: 'btc_idx', db_user: 'u', db_pass: 'p',
};

function clientConfig(){
    return {
        SYNC_MODE: 'client',
        HUB_API_HOST: 'localhost',
        HUB_PORT: 10000,
        REPLICA_DB_HOST: 'localhost',
        REPLICA_DB_PORT: 3306,
        REPLICA_DB_USER: 'user',
        REPLICA_DB_PASS: 'pass',
    };
}

function replicaDouble(lockAnswer){
    return {
        dbType: 'indexer',
        dbName: 'btc_idx',
        holdWriterLock: typeof lockAnswer === 'function' ? sinon.stub().callsFake(lockAnswer) : sinon.stub().resolves(lockAnswer),
        ensureSyncStateTable: sinon.stub().resolves(),
        readReplicaWriterMarker: sinon.stub().resolves({ marker: null, serverId: '7' }),
        writeReplicaWriterMarker: sinon.stub().resolves(),
        pursueWriterLock: sinon.stub(),
        close: sinon.stub().resolves(),
    };
}

describe('client replica claim', function(){
    let service;
    beforeEach(function(){
        service = new SyncService(clientConfig());
        sinon.stub(process, 'exit');
    });
    afterEach(function(){ sinon.restore(); });

    it('holds the writer lock with a keepalive and marks the replica for this server', async function(){
        const db = replicaDouble(true);
        assert.equal(await service.claimClientReplica(db, cfg, 'bitcoin:mainnet:indexer'), true);
        assert.equal(db.holdWriterLock.firstCall.args[0], writerLockName('btc_idx'));
        assert.ok(db.holdWriterLock.firstCall.args[1] > 0);
        assert.ok(db.ensureSyncStateTable.calledBefore(db.writeReplicaWriterMarker));
        assert.deepEqual(db.writeReplicaWriterMarker.firstCall.args, ['replica_writer', 'xchain-sync client server_id=7']);
        assert.equal(db.close.callCount, 0);
    });

    it('refuses the chain and closes its pool when another session holds the lock', async function(){
        const db = replicaDouble(false);
        assert.equal(await service.claimClientReplica(db, cfg, 'bitcoin:mainnet:indexer'), false);
        assert.equal(db.close.callCount, 1);
        assert.equal(db.writeReplicaWriterMarker.callCount, 0);
    });

    it('starts when the lock call faults and keeps retrying the lock', async function(){
        const db = replicaDouble(async () => { throw new Error('ER_NOT_SUPPORTED_YET'); });
        assert.equal(await service.claimClientReplica(db, cfg, 'bitcoin:mainnet:indexer'), true);
        assert.equal(db.close.callCount, 0);
        assert.deepEqual(db.pursueWriterLock.firstCall.args, [writerLockName('btc_idx'), db.holdWriterLock.firstCall.args[1]]);
    });

    it('discovery leaves a chain unregistered while another session holds its writer lock', async function(){
        const db = replicaDouble(false);
        sinon.stub(service.hubClient, 'getIndexerConfigs').resolves([cfg]);
        sinon.stub(service.hubClient, 'getDecoderConfigs').resolves([]);
        sinon.stub(service, 'openClientReplica').resolves(db);
        const startSync = sinon.stub(service, 'startClientSyncForChain');
        const newChains = await service.discoverChains();
        assert.equal(newChains.length, 0);
        assert.equal(service.databases.has('bitcoin:mainnet:indexer'), false);
        assert.equal(startSync.callCount, 0);
        assert.equal(db.close.callCount, 1);
    });
});
