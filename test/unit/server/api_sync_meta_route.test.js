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
const http = require('http');
const { createApp } = require('../../../src/api');
const syncMeta = require('../../../src/db/sync_meta');

const KEY = 'sync-meta-route-key';

function provider(db){
    return {
        isReady: () => true,
        getHubConfigAgeSeconds: () => 0,
        getChains: () => [],
        getDatabase: () => db,
        getSnapshotBuilder: () => null,
        getBroadcaster: () => null,
        getPoller: () => null,
        getTransparencyLog: () => null,
        getClientSync: () => null
    };
}

async function withServer(mode, db, drive){
    let cfg = { SYNC_MODE: mode, SYNC_API_KEY: KEY, TRUST_PROXY: false,
        SNAPSHOT_RATE_FULL: 1000, SNAPSHOT_RATE_INCR: 1000, TRANSPARENCY_RATE_LIMIT: 1000 };
    let server = http.createServer(createApp(provider(db), cfg));
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    try {
        let base = 'http://127.0.0.1:' + server.address().port;
        await drive(base);
    } finally {
        server.closeAllConnections();
        await new Promise(resolve => server.close(resolve));
    }
}

const get = (base, path) => fetch(base + path,
    { headers: { authorization: 'Bearer ' + KEY } });

describe('sync_meta source API route paging', function(){
    it('pages an inclusive block range with a next cursor', async function(){
        let calls = [];
        let allRows = [10, 11, 12, 13, 14].map(block_index => ({ block_index }));
        let db = {
            findSyncMetaRange: async (from, to, limit) => {
                calls.push([from, to, limit]);
                return allRows.filter(row => row.block_index >= from && row.block_index <= to).slice(0, limit);
            }
        };
        await withServer('server', db, async base => {
            let first = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=10&to=14&limit=2');
            assert.strictEqual(first.status, 200);
            assert.deepStrictEqual(await first.json(), {
                rows: [{ block_index: 10 }, { block_index: 11 }], next_cursor: 12
            });

            let second = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=12&to=14&limit=2');
            assert.strictEqual(second.status, 200);
            assert.deepStrictEqual(await second.json(), {
                rows: [{ block_index: 12 }, { block_index: 13 }], next_cursor: 14
            });

            let last = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=14&to=14&limit=2');
            assert.strictEqual(last.status, 200);
            assert.deepStrictEqual(await last.json(), {
                rows: [{ block_index: 14 }], next_cursor: null
            });
        });
        assert.deepStrictEqual(calls, [[10, 14, 3], [12, 14, 3], [14, 14, 3]]);
    });

    it('caps a requested page at 1000 rows', async function(){
        let calledWith;
        let db = {
            findSyncMetaRange: async (...args) => {
                calledWith = args;
                return Array.from({ length: 1001 }, (_, block_index) => ({ block_index }));
            }
        };
        await withServer('server', db, async base => {
            let res = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=0&to=2000&limit=999999');
            assert.strictEqual(res.status, 200);
            let body = await res.json();
            assert.strictEqual(body.rows.length, 1000);
            assert.strictEqual(body.next_cursor, 1000);
        });
        assert.deepStrictEqual(calledWith, [0, 2000, 1001]);
    });
});

describe('sync_meta source API route guards and storage', function(){
    it('applies server, indexer, range and chain guards before the read', async function(){
        let calls = 0;
        let db = { findSyncMetaRange: async () => { calls++; return []; } };
        await withServer('client', db, async base => {
            let res = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=1&to=2');
            assert.strictEqual(res.status, 403);
        });
        await withServer('server', db, async base => {
            let decoder = await get(base, '/transparency/decoder/bitcoin/regtest/source?from=1&to=2');
            assert.strictEqual(decoder.status, 400);
            let range = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=2&to=1');
            assert.strictEqual(range.status, 400);
            let zero = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=1&to=2&limit=0');
            assert.strictEqual(zero.status, 400);
            for(let query of ['from=1e2&to=200', 'from=1&to=2x', 'from=1&to=2&limit=-1']){
                let malformed = await get(base, '/transparency/indexer/bitcoin/regtest/source?' + query);
                assert.strictEqual(malformed.status, 400);
            }
        });
        await withServer('server', null, async base => {
            let res = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=1&to=2');
            assert.strictEqual(res.status, 404);
        });
        assert.strictEqual(calls, 0);
    });

    it('reads sync_meta rows in ascending block order within the range', async function(){
        let captured;
        let context = {
            doQueryStrict: async (query, args) => {
                captured = { query, args };
                return [];
            }
        };
        await syncMeta.findSyncMetaRange.call(context, 20, 30, 11);
        assert.match(captured.query, /WHERE block_index >= \? AND block_index <= \?/);
        assert.match(captured.query, /ORDER BY block_index ASC/);
        assert.match(captured.query, /LIMIT \?/);
        assert.deepStrictEqual(captured.args, [20, 30, 11]);
    });
});

describe('sync_meta source API route guards and storage', function(){
    it('propagates a strict range read failure', async function(){
        const failure = new Error('source read failed');
        const context = { doQueryStrict: async () => { throw failure; } };
        await assert.rejects(
            syncMeta.findSyncMetaRange.call(context, 20, 30, 11),
            error => error === failure
        );
    });

    it('returns an internal error when the range read fails', async function(){
        const failure = new Error('source read failed');
        let db = { findSyncMetaRange: async () => { throw failure; } };
        await withServer('server', db, async base => {
            let res = await get(base, '/transparency/indexer/bitcoin/regtest/source?from=20&to=30');
            assert.strictEqual(res.status, 500);
            const body = await res.json();
            assert.strictEqual(body.code, 'INTERNAL_ERROR');
            assert.strictEqual(Object.hasOwn(body, 'rows'), false);
        });
    });
});
