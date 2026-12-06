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
const fs = require('fs');
const sinon  = require('sinon');
const WebSocket = require('ws');
const BlockBroadcaster = require('../../../src/server/block_broadcaster');
const { getInfraTables } = require('../../../src/schema/replicated_tables');

const BINDING_COMMENT_CONSTRAINTS = [
    'filtering `event.tables` leaves infra-only subscribers receiving the full block',
    'Keeping the key identical preserves consumer decoding of filtered payloads',
    'Only successful database reads refresh this overwrite-only cache',
    'preventing a consumer silence timeout from detecting measurement loss',
    'replica_seconds_behind is unknowable and must be null',
    'distinguish measurement failure from actual height zero',
    'Return undated status unchanged because its age is unknowable',
    'Every status view uses this accessor',
    'defaulting dbType to indexer',
    'Subscriber keys isolate db types so decoder and indexer streams cannot cross',
    'wire sentinel preserves binary types that JSON.stringify would reshape',
    'Advance subscriber lag cursors only for block events',
    'send may evict a backpressured socket before cursor assignment',
    'Lag remains unknown until both sent and heartbeat heights exist; zero means caught up',
    'heartbeat height above the served tip after a reorg is also unknown',
    'Clamp ordinary negative lag to zero',
    'Reorg-invalidated heights and clients that never report both stay unknown',
    'never treat null as caught up',
    'Drop peers at the hard buffer ceiling or after a non-draining stall',
    'Reset the stall window on any downward progress so slow replicas stay connected',
    'byte ceiling bounds server memory before a stalled timer has elapsed',
    'prevents repeated bootstrap churn under sustained traffic',
    'Exclude stale validators from `total` but retain their last applied height',
    'expected_total is null when no roster establishes a denominator',
    '`unknown_count` counts records whose lag cannot be computed',
    'Roster members absent before their first POST must appear',
    'unconfigured rosters must not invent absent validators',
    'Stale takes precedence; an uncomputable lag is unknown, not zero',
    'Keep expired validators stale in place so their last height remains visible',
    'remove unrostered stale IDs to bound caller-controlled growth',
    'retain roster members until a fresh heartbeat overwrites their stale state',
    'A fresh heartbeat replaces the stale record and restores normal status'
];

function mockWs(ip){
    let ws = {
        readyState: WebSocket.OPEN,
        bufferedAmount: 0,
        _syncBuffered: 0,
        _syncChain: null,
        _syncNetwork: null,
        _syncIp: null,
        send: sinon.stub(),
        close: sinon.stub(),
        on: sinon.stub()
    };
    return ws;
}

function mockReq(ip){
    return { headers: {}, socket: { remoteAddress: ip || '127.0.0.1' } };
}

function findLongLineCommentBlocks(source){
    return source.split('\n').reduce((runs, line) => {
        if(/^\s*\/\//.test(line)) runs[runs.length - 1].push(line);
        else if(runs[runs.length - 1].length) runs.push([]);
        return runs;
    }, [[]]).filter(run => run.length > 3);
}

function findMissingCommentConstraints(source){
    const comments = source.split('\n')
        .filter(line => /^\s*\/\//.test(line))
        .map(line => line.replace(/^\s*\/\/\s?/, ''))
        .join(' ');
    return BINDING_COMMENT_CONSTRAINTS.filter(constraint => !comments.includes(constraint));
}

let broadcaster, config;

function registerHooks(){
    beforeEach(function(){
        config = { WS_MAX_PER_IP: 3, WS_BACKPRESSURE_LIMIT: 50 };
        broadcaster = new BlockBroadcaster(config);
        sinon.stub(console, 'log');
    });

    afterEach(function(){
        sinon.restore();
    });
}

describe('BlockBroadcaster', function(){
    registerHooks();

    describe('broadcast', function(){
        it('sends to all subscribers of a chain/network', function(){
            let ws1 = mockWs(), ws2 = mockWs();
            broadcaster.addSubscription(ws1, mockReq('5.5.5.5'), 'bitcoin', 'mainnet');
            broadcaster.addSubscription(ws2, mockReq('6.6.6.6'), 'bitcoin', 'mainnet');
            broadcaster.broadcast('bitcoin', 'mainnet', { type: 'block', data: 'x' });
            assert.strictEqual(ws1.send.calledOnce, true);
            assert.strictEqual(ws2.send.calledOnce, true);
        });

        it('does not send to other chain/network', function(){
            let ws1 = mockWs(), ws2 = mockWs();
            broadcaster.addSubscription(ws1, mockReq('5.5.5.5'), 'bitcoin', 'mainnet');
            broadcaster.addSubscription(ws2, mockReq('6.6.6.6'), 'litecoin', 'mainnet');
            broadcaster.broadcast('bitcoin', 'mainnet', { type: 'block' });
            assert.strictEqual(ws1.send.calledOnce, true);
            assert.strictEqual(ws2.send.called, false);
        });

        it('does nothing when no subscribers', function(){
            broadcaster.broadcast('bitcoin', 'mainnet', { type: 'block' }); // should not throw
        });

        it('infra-only subscriber receives only infra tables, filtered from event.data', function(){
            // Regression (#3621/#3874): the gate filtered event.tables (always
            // undefined for block payloads (rows live under event.data), so
            // infra-only subscribers silently received the FULL block.
            let full = mockWs(), infra = mockWs();
            broadcaster.addSubscription(full,  mockReq('7.7.7.7'), 'bitcoin', 'mainnet');
            broadcaster.addSubscription(infra, mockReq('8.8.8.8'), 'bitcoin', 'mainnet');
            infra._syncMode = 'infra-only';

            let event = { type: 'block', block_index: 5, data: {
                blocks:  [{ id: 1 }],   // infra table
                actions: [{ id: 2 }]    // non-infra table
            }};
            broadcaster.broadcast('bitcoin', 'mainnet', event, new Set(['blocks']));

            // Full subscriber still gets every table.
            let fullMsg = JSON.parse(full.send.firstCall.args[0]);
            assert.deepStrictEqual(Object.keys(fullMsg.data).sort(), ['actions', 'blocks']);

            // Infra-only subscriber gets ONLY the infra table, under `data`.
            let infraMsg = JSON.parse(infra.send.firstCall.args[0]);
            assert.strictEqual(infraMsg.sync_mode, 'infra-only');
            assert.deepStrictEqual(Object.keys(infraMsg.data), ['blocks']);
            assert.ok(!('actions' in infraMsg.data), 'non-infra table must be filtered out');
        });

    });
});

describe('broadcast implementation comments', function(){
    it('compresses long comment blocks without dropping binding constraints', function(){
        const source = fs.readFileSync(require.resolve('../../../src/server/block_broadcaster/broadcast_and_heartbeats'), 'utf8');
        assert.deepStrictEqual(findLongLineCommentBlocks(source), []);
        assert.deepStrictEqual(findMissingCommentConstraints(source), []);
    });
});

describe('BlockBroadcaster', function(){
    registerHooks();

    describe('broadcast', function(){
        it('infra-only subscriber with no matching infra tables gets an empty data set (not the full block)', function(){
            let infra = mockWs();
            broadcaster.addSubscription(infra, mockReq('9.9.9.9'), 'bitcoin', 'mainnet');
            infra._syncMode = 'infra-only';
            let event = { type: 'block', block_index: 6, data: { actions: [{ id: 1 }] } };
            broadcaster.broadcast('bitcoin', 'mainnet', event, new Set(['blocks']));
            let infraMsg = JSON.parse(infra.send.firstCall.args[0]);
            assert.deepStrictEqual(infraMsg.data, {});
        });

        it('encodes binary columns in the updated_rows channel (same wire codec as data)', function(){
            let ws = mockWs();
            broadcaster.addSubscription(ws, mockReq('1.2.3.4'), 'bitcoin', 'mainnet');
            let event = { type: 'block', block_index: 7, data: { blocks: [{ id: 1 }] },
                updated_rows: { attests: [{ action_index: 9, payload: Buffer.from('hi') }] } };
            broadcaster.broadcast('bitcoin', 'mainnet', event);
            let msg = JSON.parse(ws.send.firstCall.args[0]);
            // Buffer must serialize to the base64 binary sentinel, not {"type":"Buffer"}.
            assert.strictEqual(msg.updated_rows.attests[0].payload.__xbin__, Buffer.from('hi').toString('base64'));
        });

        it('infra-only subscriber receives the infra subset of updated_rows', function(){
            let infra = mockWs();
            broadcaster.addSubscription(infra, mockReq('2.3.4.5'), 'bitcoin', 'mainnet');
            infra._syncMode = 'infra-only';
            let event = { type: 'block', block_index: 8, data: { stakes: [{ id: 1 }] },
                updated_rows: {
                    stakes:          [{ action_index: 1 }],  // infra table → kept
                    contract_stakes: [{ action_index: 2 }]   // non-infra    → dropped
                }};
            broadcaster.broadcast('bitcoin', 'mainnet', event, new Set(['stakes']));
            let msg = JSON.parse(infra.send.firstCall.args[0]);
            assert.deepStrictEqual(Object.keys(msg.updated_rows), ['stakes']);
        });

        it('forwards durable tip markers and every infra repair journal', function(){
            const infra = mockWs();
            broadcaster.addSubscription(infra, mockReq('2.3.4.6'), 'bitcoin', 'mainnet');
            infra._syncMode = 'infra-only';
            const kept = ['blocks', 'sync_meta', 'actions', 'unstakes',
                'capability_slash_debits', 'anchor_reward_reconcile_log', 'rollcall_absences'];
            const data = { transactions: [{ tx_index: 1 }] };
            for(const table of kept) data[table] = [{ marker: table }];
            const event = { type: 'block', block_index: 9, data,
                updated_rows: {
                    unstakes: [{ action_index: 1 }],
                    transactions: [{ tx_index: 1 }]
                } };

            broadcaster.broadcast('bitcoin', 'mainnet', event, getInfraTables('indexer'));
            const msg = JSON.parse(infra.send.firstCall.args[0]);
            assert.deepStrictEqual(Object.keys(msg.data).sort(), kept.sort());
            assert.deepStrictEqual(Object.keys(msg.updated_rows), ['unstakes']);
        });
    });
});

describe('BlockBroadcaster', function(){
    registerHooks();

    describe('broadcast to an infra-only subscriber', function(){
        // buildInfraMessage encodes the RAW event on its own, apart from the full
        // subscriber's wire event, so each of its two encodeTables calls needs its own pin.
        it('sends binary columns in data and updated_rows as the __xbin__ wire sentinel', function(){
            let infra = mockWs();
            broadcaster.addSubscription(infra, mockReq('3.4.5.6'), 'bitcoin', 'mainnet');
            infra._syncMode = 'infra-only';
            let event = { type: 'block', block_index: 9,
                data: {
                    stakes:  [{ id: 1, blob: Buffer.from('infra-data'), amount: 12345678901234567890n }],
                    actions: [{ id: 2, blob: Buffer.from('dropped') }]
                },
                updated_rows: {
                    stakes:          [{ action_index: 1, payload: Buffer.from('infra-upd') }],
                    contract_stakes: [{ action_index: 2, payload: Buffer.from('x') }]
                }};
            broadcaster.broadcast('bitcoin', 'mainnet', event, new Set(['stakes']));
            let raw = infra.send.firstCall.args[0];
            // A Buffer that skipped the codec serializes as {"type":"Buffer",...} and corrupts the blob.
            assert.ok(!raw.includes('"type":"Buffer"'), 'no raw Buffer may reach the infra-only wire');
            let msg = JSON.parse(raw);
            assert.strictEqual(msg.sync_mode, 'infra-only');
            assert.strictEqual(msg.data.stakes[0].blob.__xbin__, Buffer.from('infra-data').toString('base64'));
            assert.strictEqual(msg.updated_rows.stakes[0].payload.__xbin__, Buffer.from('infra-upd').toString('base64'));
            // BigInt columns leave as decimal strings through the infra path's own replacer.
            assert.strictEqual(msg.data.stakes[0].amount, '12345678901234567890');
            assert.deepStrictEqual(Object.keys(msg.data), ['stakes']);
            assert.deepStrictEqual(Object.keys(msg.updated_rows), ['stakes']);
        });
    });
});
