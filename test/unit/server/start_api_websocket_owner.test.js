/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 **********************************************************************
 *
 * Resource ceilings on the WebSocket server startApi actually installs.
 * The test starts the production owner with only its database service stubbed,
 * upgrades through the real HTTP listener, and asserts at accepted sockets.
 *
 ********************************************************************/

'use strict';

const assert = require('assert');
const http = require('http');
const net = require('net');
const proxyquire = require('proxyquire');
const WebSocket = require('ws');

const FRAME = Buffer.alloc(256 * 1024, 7);
const INBOUND_CEILING = 16 * 1024 * 1024;
const PROCESS_EVENTS = ['SIGTERM', 'SIGINT', 'uncaughtException', 'unhandledRejection'];

function upgrade(port) {
    const socket = net.connect(port, '127.0.0.1');
    socket.on('error', () => {});
    socket.once('connect', () => {
        socket.write('GET /subscribe/indexer/bitcoin/regtest HTTP/1.1\r\nHost: 127.0.0.1\r\n'
            + 'Upgrade: websocket\r\nConnection: Upgrade\r\n'
            + 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
    });
    return socket;
}

function oversizeHeader() {
    const header = Buffer.alloc(14);
    header[0] = 0x82;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(INBOUND_CEILING + 1), 2);
    return header;
}

async function nextAccepted(owner) {
    for (let i = 0; i < 200 && !owner.accepted.length; i += 1)
        await new Promise((resolve) => setTimeout(resolve, 10));
    assert.ok(owner.accepted.length > 0, 'startApi accepted no WebSocket upgrade');
    const ws = owner.accepted.shift();
    ws.on('error', () => {});
    return ws;
}

async function bootOwner() {
    const priorEnv = new Map([
        ['SYNC_API_PORT', process.env.SYNC_API_PORT],
        ['SYNC_MODE', process.env.SYNC_MODE],
        ['WS_BACKPRESSURE_MAX_BYTES', process.env.WS_BACKPRESSURE_MAX_BYTES]
    ]);
    process.env.SYNC_API_PORT = '0';
    process.env.SYNC_MODE = 'client';
    process.env.WS_BACKPRESSURE_MAX_BYTES = String(64 * 1024);

    const accepted = [];
    const servers = [];
    const webSocketServers = new Set();
    const before = new Map(PROCESS_EVENTS.map((event) => [event, new Set(process.listeners(event))]));
    const realCreateServer = http.createServer;
    const realHandleUpgrade = WebSocket.WebSocketServer.prototype.handleUpgrade;
    WebSocket.WebSocketServer.prototype.handleUpgrade = function (...args) {
        webSocketServers.add(this);
        return Reflect.apply(realHandleUpgrade, this, args);
    };

    class SyncServiceStub {
        start() { return Promise.resolve(); }
        getBroadcaster() { return { addSubscription: (ws) => accepted.push(ws), evictStaleValidators() {} }; }
        getChains() { return []; }
        getDatabase() { return {}; }
    }

    try {
        const api = proxyquire.noPreserveCache()('../../../src/api', {
            http: {
                createServer(app) {
                    const server = realCreateServer(app);
                    servers.push(server);
                    return server;
                }
            },
            './sync_service': SyncServiceStub
        });
        await api.startApi();
        const server = servers[0];
        if (!server.listening) await new Promise((resolve) => server.once('listening', resolve));
        return { accepted, before, clients: [], priorEnv, realHandleUpgrade, server, webSocketServers };
    } catch (error) {
        WebSocket.WebSocketServer.prototype.handleUpgrade = realHandleUpgrade;
        throw error;
    }
}

async function closeOwner(owner) {
    WebSocket.WebSocketServer.prototype.handleUpgrade = owner.realHandleUpgrade;
    // Upgraded sockets outlive closeAllConnections, so a failed assertion must not leave one holding close().
    for (const socket of owner.clients) socket.destroy();
    for (const ws of owner.accepted) ws.terminate();
    for (const wss of owner.webSocketServers) wss.close();
    owner.server.closeAllConnections();
    if (owner.server.listening) await new Promise((resolve) => owner.server.close(resolve));
    for (const event of PROCESS_EVENTS) {
        for (const fn of process.listeners(event)) if (!owner.before.get(event).has(fn)) process.removeListener(event, fn);
    }
    for (const [key, value] of owner.priorEnv) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
    }
}

describe('sync startApi WebSocket owner enforces resource ceilings', function () {
    this.timeout(30000);

    it('refuses an oversize frame and terminates a stalled reader', async function () {
        const owner = await bootOwner();
        try {
            const oversizeSocket = upgrade(owner.server.address().port);
            owner.clients.push(oversizeSocket);
            const oversizeWs = await nextAccepted(owner);
            const refused = new Promise((resolve) => oversizeWs.once('error', (err) => resolve(err && err.code)));
            oversizeSocket.write(oversizeHeader());
            const code = await Promise.race([refused, new Promise((r) => setTimeout(() => r('accepted'), 1500))]);
            assert.strictEqual(code, 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH', 'startApi accepted an oversize frame');
            oversizeSocket.destroy();
            oversizeWs.terminate();

            const stalledSocket = upgrade(owner.server.address().port);
            owner.clients.push(stalledSocket);
            stalledSocket.once('data', () => stalledSocket.pause());
            const stalledWs = await nextAccepted(owner);
            for (let i = 0; i < 200 && stalledWs.readyState === WebSocket.OPEN; i += 1) {
                Reflect.apply(stalledWs.send, stalledWs, [FRAME]);
                if (i % 8 === 0) await new Promise((resolve) => setImmediate(resolve));
            }
            assert.notStrictEqual(stalledWs.readyState, WebSocket.OPEN,
                'startApi kept a stalled reader open');
            stalledSocket.destroy();
            stalledWs.terminate();
        } finally {
            await closeOwner(owner);
        }
    });
});
