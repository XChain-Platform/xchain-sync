// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const { strict: assert } = require('assert');
const sinon = require('sinon');
const proxyquire = require('proxyquire').noCallThru();
const Utility = require('../../../src/util');

// One scripted session: each query resolves the next entry, or rejects when it is an Error.
function lockSession(results){
    const conn = { query: sinon.stub(), end: sinon.stub().resolves(), destroy: sinon.stub() };
    results.forEach((result, i) => {
        if(result instanceof Error) conn.query.onCall(i).rejects(result);
        else conn.query.onCall(i).resolves(result);
    });
    return conn;
}

function databaseWith(sessions){
    const pool = { getConnection: sinon.stub().rejects(new Error('no pooled connection in this test')), end: sinon.stub().resolves() };
    const mariadb = { createPool: sinon.stub().returns(pool), createConnection: sinon.stub() };
    sessions.forEach((conn, i) => mariadb.createConnection.onCall(i).resolves(conn));
    const Database = proxyquire('../../../src/db', { mariadb });
    const db = new Database('replica', 3306, 'btc_mainnet', 'user', 'pass', new Utility(), 'indexer');
    return { db, pool, mariadb };
}

describe('replica writer lock session', function(){
    afterEach(function(){ sinon.restore(); });

    it('takes GET_LOCK without waiting on a session outside the pool', async function(){
        const conn = lockSession([[{ got: 1 }]]);
        const { db, pool, mariadb } = databaseWith([conn]);
        assert.equal(await db.holdWriterLock('xchain-sync:writer:btc_mainnet', 0), true);
        assert.match(conn.query.firstCall.args[0], /GET_LOCK\(\?, 0\)/);
        assert.deepEqual(conn.query.firstCall.args[1], ['xchain-sync:writer:btc_mainnet']);
        assert.equal(mariadb.createConnection.firstCall.args[0].database, 'btc_mainnet');
        assert.equal(pool.getConnection.callCount, 0);
        assert.equal(conn.end.callCount, 0);
    });

    it('answers false and ends the session when another session holds the lock', async function(){
        const conn = lockSession([[{ got: 0 }]]);
        const { db } = databaseWith([conn]);
        assert.equal(await db.holdWriterLock('xchain-sync:writer:btc_mainnet', 0), false);
        assert.equal(conn.end.callCount, 1);
        assert.equal(db.writerLock, null);
    });

    it('rejects and ends the session when GET_LOCK faults', async function(){
        const conn = lockSession([new Error('ER_NOT_SUPPORTED_YET')]);
        const { db } = databaseWith([conn]);
        await assert.rejects(db.holdWriterLock('xchain-sync:writer:btc_mainnet', 0), /ER_NOT_SUPPORTED_YET/);
        assert.equal(conn.end.callCount, 1);
    });

    it('ends the lock session when the database closes', async function(){
        const conn = lockSession([[{ got: 1 }]]);
        const { db, pool } = databaseWith([conn]);
        await db.holdWriterLock('xchain-sync:writer:btc_mainnet', 0);
        await db.close();
        assert.equal(conn.end.callCount, 1);
        assert.ok(conn.end.calledBefore(pool.end));
        assert.equal(db.writerLock, null);
    });

    it('keepalive replaces a session that lost the lock', async function(){
        const clock = sinon.useFakeTimers();
        const first = lockSession([[{ got: 1 }], [{ held: 0 }]]);
        const second = lockSession([[{ got: 1 }]]);
        const { db, mariadb } = databaseWith([first, second]);
        await db.holdWriterLock('xchain-sync:writer:btc_mainnet', 1000);
        await clock.tickAsync(1000);
        assert.match(first.query.secondCall.args[0], /IS_USED_LOCK\(\?\) = CONNECTION_ID\(\)/);
        assert.equal(first.end.callCount, 1);
        assert.equal(mariadb.createConnection.callCount, 2);
        assert.equal(db.writerLock.conn, second);
        await db.releaseWriterLock();
        assert.equal(second.end.callCount, 1);
        await clock.tickAsync(5000);
        assert.equal(mariadb.createConnection.callCount, 2);
    });
});

describe('replica writer lock pursuit', function(){
    afterEach(function(){ sinon.restore(); });

    it('keeps retrying a lock whose first take faulted until a tick takes it', async function(){
        const clock = sinon.useFakeTimers();
        const later = lockSession([[{ got: 1 }]]);
        const { db, mariadb } = databaseWith([]);
        mariadb.createConnection.onCall(0).rejects(new Error('ECONNRESET'));
        mariadb.createConnection.onCall(1).resolves(later);
        db.pursueWriterLock('xchain-sync:writer:btc_mainnet', 1000);
        assert.equal(db.writerLock.conn, null);
        await clock.tickAsync(1000);
        assert.equal(db.writerLock.conn, null);
        await clock.tickAsync(1000);
        assert.equal(db.writerLock.conn, later);
        await db.close();
        assert.equal(later.end.callCount, 1);
    });

    it('runs one keepalive tick at a time, so a slow take opens no second session', async function(){
        const clock = sinon.useFakeTimers();
        const { db, mariadb } = databaseWith([]);
        let finishTake;
        mariadb.createConnection.onCall(0).returns(new Promise(resolve => { finishTake = resolve; }));
        db.pursueWriterLock('xchain-sync:writer:btc_mainnet', 1000);
        await clock.tickAsync(3000);
        assert.equal(mariadb.createConnection.callCount, 1);
        const conn = lockSession([[{ got: 1 }]]);
        finishTake(conn);
        await clock.tickAsync(0);
        assert.equal(db.writerLock.conn, conn);
        await db.releaseWriterLock();
    });
});

describe('replica writer marker reads', function(){
    afterEach(function(){ sinon.restore(); });

    it('reads the marker and server_id in one strict statement that creates nothing', async function(){
        const { db } = databaseWith([]);
        db.doQuery = sinon.stub().resolves([{ marker: 'xchain-sync client server_id=7', server_id: 7 }]);
        const read = await db.readReplicaWriterMarker('replica_writer');
        assert.deepEqual(read, { marker: 'xchain-sync client server_id=7', serverId: '7' });
        const [sql, args, conn, opts] = db.doQuery.firstCall.args;
        assert.match(sql, /@@server_id/);
        assert.doesNotMatch(sql, /CREATE/i);
        assert.deepEqual(args, ['replica_writer']);
        assert.equal(conn, undefined);
        assert.deepEqual(opts, { rethrow: true });
    });

    it('writes the marker as a strict upsert with no table ensure', async function(){
        const { db } = databaseWith([]);
        db.doQuery = sinon.stub().resolves({ affectedRows: 1 });
        db.ensureSyncStateTable = sinon.stub().rejects(new Error('DDL inside a transaction'));
        await db.writeReplicaWriterMarker('replica_writer', 'xchain-sync client server_id=7');
        assert.match(db.doQuery.firstCall.args[0], /INSERT INTO sync_state/);
        assert.deepEqual(db.doQuery.firstCall.args[3], { rethrow: true });
        assert.equal(db.ensureSyncStateTable.callCount, 0);
    });
});
