// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// A subscriber that completes the handshake and stops reading must not grow
// the server's send buffer without bound, whichever path calls send.

const assert    = require('assert');
const fs        = require('fs');
const path      = require('path');
const http      = require('http');
const net       = require('net');
const WebSocket = require('ws');
const { createSubscriberWss } = require('../../../src/api');
const { CappedWebSocket } = require('../../../src/server/capped_websocket');
const { siblingCheckout, skipOrFail } = require('../../helpers/sibling_checkout.js');

const FRAME = Buffer.alloc(1024 * 1024, 7);

function stalledClient(port) {
    const socket = net.connect(port, '127.0.0.1');
    socket.on('error', () => {});
    socket.once('connect', () => {
        socket.write('GET /subscribe/indexer/litecoin/regtest HTTP/1.1\r\nHost: 127.0.0.1\r\n'
            + 'Upgrade: websocket\r\nConnection: Upgrade\r\n'
            + 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
        socket.pause();
    });
    return socket;
}

describe('subscriber WebSocket send buffer ceiling', function () {
  this.timeout(30000);
  it('builds accepted sockets from the capped class and terminates a stalled reader', async function () {
    const wss = createSubscriberWss();
    const server = http.createServer();
    const accepted = new Promise((resolve) => {
        server.on('upgrade', (req, socket, head) => wss.handleUpgrade(req, socket, head, resolve));
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    const client = stalledClient(server.address().port);
    const ws = await accepted;
    ws.on('error', () => {});
    try {
        assert.ok(ws instanceof CappedWebSocket, 'accepted socket is a CappedWebSocket');
        const ceiling = ws.maxBufferedBytes;
        let peak = 0;
        for (let i = 0; i < 2 * ceiling / FRAME.length && ws.readyState === WebSocket.OPEN; i += 1) {
            Reflect.apply(ws.send, ws, [FRAME]);
            peak = Math.max(peak, ws.bufferedAmount);
            if (i % 8 === 0) await new Promise((r) => setImmediate(r));
        }
        assert.notStrictEqual(ws.readyState, WebSocket.OPEN, 'stalled reader is terminated');
        assert.ok(peak <= ceiling + 2 * FRAME.length, 'buffer peaked at ' + peak + ' for a ceiling of ' + ceiling);
    } finally {
        client.destroy();
        ws.terminate();
        wss.close();
        await new Promise((r) => server.close(r));
    }
  });

  // The hub copy is canonical: edit it there, then copy it here unchanged.
  it('keeps the capped socket class byte-identical to the hub copy', function () {
    const theirs = path.join(__dirname, '../../../../xchain-hub/src/peers/capped_websocket.js');
    if (!skipOrFail(this, siblingCheckout(__dirname, theirs), 'the capped socket twin check')) return;
    const ours = path.join(__dirname, '../../../src/server/capped_websocket.js');
    assert.strictEqual(fs.readFileSync(ours, 'utf8'), fs.readFileSync(theirs, 'utf8'));
  });
});
