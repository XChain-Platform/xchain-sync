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
const WebSocket = require('ws');
const BlockBroadcaster = require('../../../src/server/block_broadcaster');

const REVEALED = { address_id: 26963, pubkey: '0371ac8b18ae676b93208bf1c78be2492570db83fa2cdb6618ff2d3115005139a1' };

function mockWs(){
    return { readyState: WebSocket.OPEN, bufferedAmount: 0, _syncBuffered: 0,
        send: sinon.stub(), close: sinon.stub(), on: sinon.stub() };
}

function mockReq(ip){
    return { headers: {}, socket: { remoteAddress: ip } };
}

describe('BlockBroadcaster snapshot_rows channel @regression', function(){
    let broadcaster;
    beforeEach(function(){
        broadcaster = new BlockBroadcaster({ WS_MAX_PER_IP: 3 });
        sinon.stub(console, 'log');
    });
    afterEach(function(){ sinon.restore(); });

    it('sends revealed keys to a full subscriber through the wire codec', function(){
        const ws = mockWs();
        broadcaster.addSubscription(ws, mockReq('1.2.3.4'), 'bitcoin', 'testnet');
        const event = { type: 'block', block_index: 167086, data: { blocks: [{ id: 1 }] },
            snapshot_rows: { pubkeys: [REVEALED], probe: [{ blob: Buffer.from('hi') }] } };

        broadcaster.broadcast('bitcoin', 'testnet', event);

        const msg = JSON.parse(ws.send.firstCall.args[0]);
        assert.deepStrictEqual(msg.snapshot_rows.pubkeys, [REVEALED]);
        assert.strictEqual(msg.snapshot_rows.probe[0].blob.__xbin__, Buffer.from('hi').toString('base64'));
        assert.strictEqual(msg.data.pubkeys, undefined);
    });

    it('drops the channel for an infra-only subscriber', function(){
        const infra = mockWs();
        broadcaster.addSubscription(infra, mockReq('8.8.8.8'), 'bitcoin', 'testnet');
        infra._syncMode = 'infra-only';
        const event = { type: 'block', block_index: 167086, data: { blocks: [{ id: 1 }] },
            snapshot_rows: { pubkeys: [REVEALED] } };

        broadcaster.broadcast('bitcoin', 'testnet', event, new Set(['blocks']));

        const msg = JSON.parse(infra.send.firstCall.args[0]);
        assert.strictEqual(msg.sync_mode, 'infra-only');
        assert.strictEqual('snapshot_rows' in msg, false);
    });
});
