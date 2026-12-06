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
 * Inbound and outbound frame ceilings on every sync WebSocket server: each
 * factory in the production registry, plus the server src/api.js builds for
 * subscribers (createSubscriberWss). Over a real upgrade, each must refuse a
 * frame that declares more than 16 MiB and terminate a peer that stops
 * reading.
 *
 ********************************************************************/

'use strict';

const assert    = require('assert');
const http      = require('http');
const net       = require('net');
const WebSocket = require('ws');
const { websocketServerFactories } =
    require('../../../src/server/request_resource_caps/websocket_server_registry.js');
const { createSubscriberWss } = require('../../../src/api');

const INBOUND_CEILING = 16 * 1024 * 1024;
const FRAME = Buffer.alloc(256 * 1024, 7);

function servers() {
    const out = Object.entries(websocketServerFactories)
        .map(([name, factory]) => ['registry ' + name, () => factory({ WebSocket, backpressure: 256 * 1024 })]);
    out.push(['api createSubscriberWss', () => createSubscriberWss()]);
    return out;
}

function upgrade(port) {
    const socket = net.connect(port, '127.0.0.1');
    socket.on('error', () => {});
    socket.once('connect', () => {
        socket.write('GET /subscribe/indexer/litecoin/regtest HTTP/1.1\r\nHost: 127.0.0.1\r\n'
            + 'Upgrade: websocket\r\nConnection: Upgrade\r\n'
            + 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
    });
    return socket;
}

async function accept(build) {
    const wss = build();
    const server = http.createServer();
    const accepted = new Promise((resolve) => {
        server.on('upgrade', (req, socket, head) => wss.handleUpgrade(req, socket, head, resolve));
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const socket = upgrade(server.address().port);
    const ws = await accepted;
    ws.on('error', () => {});
    return { wss, server, socket, ws };
}

async function close(ctx) {
    ctx.socket.destroy();
    ctx.ws.terminate();
    ctx.wss.close();
    await new Promise((resolve) => ctx.server.close(resolve));
}

// A masked binary frame header that declares one byte more than the ceiling.
function oversizeHeader() {
    const header = Buffer.alloc(14);
    header[0] = 0x82;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(INBOUND_CEILING + 1), 2);
    return header;
}

describe('sync WebSocket servers enforce inbound and outbound frame ceilings', function () {
  this.timeout(30000);

  for (const [name, build] of servers()) {
    it(name + ' refuses an oversize inbound frame and terminates a stalled reader', async function () {
      const ctx = await accept(build);
      try {
        const refused = new Promise((resolve) => ctx.ws.once('error', (err) => resolve(err && err.code)));
        ctx.socket.write(oversizeHeader());
        const code = await Promise.race([refused, new Promise((r) => setTimeout(() => r('accepted'), 1500))]);
        assert.strictEqual(code, 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH', name + ' accepted a frame over the ceiling');
      } finally {
        await close(ctx);
      }
      const stalled = await accept(build);
      try {
        stalled.socket.once('data', () => stalled.socket.pause());
        for (let i = 0; i < 400 && stalled.ws.readyState === WebSocket.OPEN; i += 1) {
          Reflect.apply(stalled.ws.send, stalled.ws, [FRAME]);
          if (i % 8 === 0) await new Promise((resolve) => setImmediate(resolve));
        }
        assert.notStrictEqual(stalled.ws.readyState, WebSocket.OPEN, name + ' left a stalled reader open');
      } finally {
        await close(stalled);
      }
    });
  }
});
