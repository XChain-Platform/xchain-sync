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
const EventEmitter = require('events');
const sinon = require('sinon');
const ClientSync = require('../../../../src/client/sync');
const Utility = require('../../../../src/util');
const HashVerifier = require('../../../../src/client/hash_verifier');

const SOURCES = 'http://a:3006,http://b:3006';
let activeSyncs;

function makeSync(){
    const db = {
        dbName: 'test_db', dbType: 'indexer',
        getLastBlock: sinon.stub().resolves(10), getBlockHashRow: sinon.stub().resolves(null),
        getActiveHalt: sinon.stub().resolves(null), doQuery: sinon.stub().resolves([])
    };
    const config = {
        SYNC_SOURCES: SOURCES, VERIFY_HASHES: false, VERIFY_RECOMPUTE: false,
        VERIFY_STATE_HASH: false, VERIFY_STATE_COMMITMENT: false,
        CLIENT_RECONNECT_DELAY: 100, HASH_CONFIRM_TIMEOUT: 5000,
        MAX_ROLLBACK_DEPTH: 10, WS_MAX_PAYLOAD: 400,
        WS_MAX_PENDING_BYTES_PER_SOURCE: 500,
        WS_MAX_PENDING_EVENTS_PER_SOURCE: 2, SNAPSHOT_MAX_CONTENT: 1024
    };
    const sync = new ClientSync('bitcoin', 'mainnet', db,
        { applyBlock: sinon.stub().resolves() }, { rollback: sinon.stub().resolves() },
        new HashVerifier(), config, new Utility());
    activeSyncs.push(sync);
    return sync;
}

function socket(){
    const ws = new EventEmitter();
    ws.close = sinon.stub();
    ws.terminate = sinon.stub();
    return ws;
}

function status(height, padding){
    return Buffer.from(JSON.stringify({ type: 'status', block_height: height, padding }));
}

function registerOverflowTest(){
    it('disconnects an overflowing source without accepting its liveness evidence', async function(){
        const sync = makeSync();
        const first = socket();
        const second = socket();
        let release;
        sync.running = true;
        sync.lastAppliedBlock = 10;
        sync.wsConns = [first, second];
        sinon.stub(sync, 'armStreamWatchdog');
        sinon.stub(sync, 'handleEvent').onFirstCall().returns(new Promise(resolve => { release = resolve; }));

        sync.handleWebSocketMessage(status(11, 'x'.repeat(100)), sync.sources[0], 0, first);
        sync.handleWebSocketMessage(status(12, 'x'.repeat(100)), sync.sources[0], 0, first);
        const acceptedTip = sync['_sourceLastReportedTip'].get(0);
        const acceptedAt = sync['_sourceLastWsEventAt'].get(0);
        sync.handleWebSocketMessage(status(99, 'x'.repeat(300)), sync.sources[0], 0, first);

        assert.strictEqual(first.terminate.calledOnce, true);
        assert.strictEqual(sync.wsConns[0], null);
        assert.strictEqual(sync['_sourcesNeedingRecovery'].has(0), true);
        assert.strictEqual(sync['_reconnectTimers'].has(0), true);
        assert.strictEqual(sync['_sourceLastReportedTip'].get(0), acceptedTip);
        assert.strictEqual(sync['_sourceLastWsEventAt'].get(0), acceptedAt);
        assert.ok(sync['_wsPendingEventCount'].get(0) <= 2);
        assert.ok(sync['_wsPendingBytes'].get(0) <= 500);

        sync.handleWebSocketMessage(status(13, ''), sync.sources[1], 1, second);
        assert.strictEqual(second.terminate.called, false);
        assert.strictEqual(sync['_wsPendingEventCount'].get(1), 1);

        release();
        await sync['_wsEventChain'];
        assert.strictEqual(sync['_wsPendingEventCount'].has(0), false);
        assert.strictEqual(sync['_wsPendingBytes'].has(0), false);
        assert.strictEqual(sync['_wsPendingEventCount'].has(1), false);
    });
}

function registerRejectedHandlerTest(){
    it('releases the source budget when an event handler rejects', async function(){
        const sync = makeSync();
        const ws = socket();
        sync.wsConns[0] = ws;
        sinon.stub(sync, 'armStreamWatchdog');
        sinon.stub(sync, 'handleEvent').rejects(new Error('handler failed'));

        sync.handleWebSocketMessage(status(11, ''), sync.sources[0], 0, ws);
        await sync['_wsEventChain'];

        assert.strictEqual(sync['_wsPendingEventCount'].has(0), false);
        assert.strictEqual(sync['_wsPendingBytes'].has(0), false);
    });
}

function registerStaleSocketTest(){
    it('does not count a message from a stale socket', function(){
        const sync = makeSync();
        const current = socket();
        sync.wsConns[0] = current;

        sync.handleWebSocketMessage(status(11, ''), sync.sources[0], 0, socket());

        assert.strictEqual(sync['_wsPendingEventCount'].has(0), false);
        assert.strictEqual(sync['_wsPendingBytes'].has(0), false);
    });
}

describe('ClientSync WebSocket event queue bounds @regression', function(){
    beforeEach(function(){
        activeSyncs = [];
        sinon.stub(console, 'log'); sinon.stub(console, 'error'); sinon.stub(console, 'warn');
    });
    afterEach(async function(){
        try {
            await Promise.all(activeSyncs.map(sync => sync.stop()));
        } finally {
            activeSyncs = [];
            sinon.restore();
        }
    });
    registerOverflowTest();
    registerRejectedHandlerTest();
    registerStaleSocketTest();
});
