// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// A LINK that ties an older FILE to a token makes the indexer write a mappings_files
// row under the FILE's action_index, so the row belongs to an earlier block than the
// one that wrote it. These tests run the indexer's own writer on a real source
// database, move blocks through the real payload builder, snapshot builder and
// applier, and require the replica to hold exactly the source's rows.

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const sinon = require('sinon');
const axios = require('axios');
const testDb = require('./helpers/testDb');
const { runIncremental } = require('./incremental_window.test/helpers/snapshot_run');
const Database = require('../../src/db');
const ServerPoller = require('../../src/server/poller');
const SnapshotBuilder = require('../../src/server/snapshot_builder');
const ClientApplier = require('../../src/client/applier');
const ClientRollback = require('../../src/client/rollback');
const ClientSync = require('../../src/client/sync');
const { encodeTables, bigIntReplacer } = require('../../src/util/wire_codec');

const SQL_DIR = process.env.XCHAIN_INDEXER_SQL_PATH
    || path.join(__dirname, '..', '..', '..', 'xchain-indexer', 'src', 'sql');
const MAPPER_FILE = path.join(SQL_DIR, '..', 'chain', 'mapper.js');
const WRITER_FILE = path.join(SQL_DIR, '..', 'db', 'mappings', 'index.js');

const SOURCE = 'xchain_sync_test_link_source';
const REPLICA = 'xchain_sync_test_link_replica';
const OWNER = 'owner-address';
const ACTION_IDS = { ISSUE: 1, FILE: 2, LINK: 3 };
const TICK_IDS = { ALPHA: 11, BETA: 12 };

const wire = (value) => JSON.parse(JSON.stringify(value, bigIntReplacer));

// The production database class over the suite's connection settings.
function openDatabase(name) {
    const db = new Database(process.env.TEST_DB_HOST || '127.0.0.1',
        parseInt(process.env.TEST_DB_PORT, 10) || 3306, name,
        process.env.TEST_DB_USER || 'root', process.env.TEST_DB_PASS, testDb.util, 'indexer');
    db.network = 'regtest';
    return db;
}

// The indexer's mapper and mapping writer over the source database. Only the
// action and token lookups are answered here; the row is theirs.
function indexerMapper(source) {
    const Mapper = require(MAPPER_FILE);
    const writer = require(WRITER_FILE);
    const isNull = (v) => v === null || v === undefined || v === '';
    const lookups = {
        util: { isNull },
        doQuery: (sql, args) => source.doQuery(sql, args, undefined, { rethrow: true }),
        createTicker: async (tick) => TICK_IDS[tick],
        createFileMapping: writer.createFileMapping,
        createActionMappings: writer.createActionMappings,
        getTokenInfo: async (tick) => ({ TICK: tick, OWNER }),
        getActionData: async (index) => {
            const rows = await source.doQuery(
                'SELECT a.action_index, ia.action, t.tick FROM actions a ' +
                'JOIN index_actions ia ON ia.id = a.action_id ' +
                'LEFT JOIN issues i ON i.action_index = a.action_index ' +
                'LEFT JOIN index_tickers t ON t.id = i.tick_id WHERE a.action_index = ?', [index]);
            return rows.length ? rows[0] : null;
        }
    };
    return new Mapper({ config: { COIN: 'BTC' }, decoderDb: null, indexerDb: lookups,
        util: { isNull, getAddressesList: () => ({}) } });
}

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    let source, replica, mapper, poller, builder, applier, rollback, writes;

    before(async function () {
        if (!fs.existsSync(MAPPER_FILE)) {
            if (process.env.XCHAIN_REQUIRE_SIBLINGS === '1')
                throw new Error('the sibling indexer is required: ' + MAPPER_FILE);
            return this.skip();
        }
        for (const name of [SOURCE, REPLICA]) {
            await testDb.dropDatabase(name);
            const seed = await testDb.createDatabase(name);
            await testDb.seedSchema(seed);
            await seed.close();
        }
        source = openDatabase(SOURCE);
        replica = openDatabase(REPLICA);
        mapper = indexerMapper(source);
        builder = new SnapshotBuilder(testDb.util);
    });

    after(async function () {
        sinon.restore();
        for (const db of [source, replica]) if (db) await db.pool.end();
        for (const name of [SOURCE, REPLICA]) await testDb.dropDatabase(name);
    });

    const TABLES = ['blocks', 'actions', 'issues', 'files', 'links', 'mappings_files',
        'index_actions', 'index_tickers', 'index_statuses', 'index_coins'];

    beforeEach(async function () {
        for (const db of [source, replica])
            for (const table of TABLES) await db.doQuery('DELETE FROM `' + table + '`', [], undefined, { rethrow: true });
        writes = (sql, args) => source.doQuery(sql, args, undefined, { rethrow: true });
        for (const [action, id] of Object.entries(ACTION_IDS))
            await writes('INSERT INTO index_actions (id, action) VALUES (?, ?)', [id, action]);
        for (const [tick, id] of Object.entries(TICK_IDS))
            await writes('INSERT INTO index_tickers (id, tick) VALUES (?, ?)', [id, tick]);
        await writes('INSERT INTO index_statuses (id, status) VALUES (1, ?)', ['valid']);
        await writes('INSERT INTO index_coins (id, coin) VALUES (1, ?)', ['BTC']);
        poller = new ServerPoller('bitcoin', 'regtest', source, null, null, { SYNC_POLL_INTERVAL: 1000 }, testDb.util);
        applier = new ClientApplier(replica, testDb.util, 'bitcoin', 'regtest');
        rollback = new ClientRollback(replica, testDb.util, 'BTC', 'regtest');
    });

    // ── The source chain ────────────────────────────────────────────

    const block = (height) => writes('INSERT INTO blocks (block_index, block_time) VALUES (?, ?)', [height, 1700000000 + height]);
    const action = (index, height, type) => writes(
        'INSERT INTO actions (action_index, block_index, action_id) VALUES (?, ?, ?)', [index, height, ACTION_IDS[type]]);

    async function issue(index, height, tick) {
        await action(index, height, 'ISSUE');
        await writes('INSERT INTO issues (action_index, tick_id, status_id) VALUES (?, ?, 1)', [index, TICK_IDS[tick]]);
    }
    async function file(index, height) {
        await action(index, height, 'FILE');
        await writes('INSERT INTO files (action_index, name, status_id) VALUES (?, ?, 1)', [index, 'image']);
    }
    async function link(index, height, fileIndex, issueIndex) {
        await action(index, height, 'LINK');
        await writes('INSERT INTO links (action_index, coin1_id, coin1_action_index, coin2_id, coin2_action_index, status_id) ' +
            'VALUES (?, 1, ?, 1, ?, 1)', [index, fileIndex, issueIndex]);
        await mapper.createMappings({ ACTION: 'LINK', ACTION_INDEX: index, STATUS: 'valid', SOURCE: OWNER,
            COIN1: 'BTC', COIN1_ACTION_INDEX: fileIndex, COIN2: 'BTC', COIN2_ACTION_INDEX: issueIndex });
    }
    // What the indexer's rollback does to these tables: every row at or above the
    // first orphaned action goes, so a row under an older file stays.
    async function takeBackSource(height) {
        const [{ first }] = await source.doQuery('SELECT MIN(action_index) AS first FROM actions WHERE block_index >= ?', [height]);
        if (first !== null)
            for (const table of ['issues', 'files', 'links', 'mappings_files', 'actions'])
                await writes('DELETE FROM `' + table + '` WHERE action_index >= ?', [first]);
        await writes('DELETE FROM blocks WHERE block_index >= ?', [height]);
    }

    // ── The channels ────────────────────────────────────────────────

    async function stream(height) {
        const payload = await poller.buildBlockPayload(height);
        const event = wire({ ...payload, data: encodeTables(payload.data) });
        assert.strictEqual(await applier.applyBlock(event), true, 'block ' + height + ' applied');
        return event;
    }
    async function catchUp(since) {
        const payload = JSON.parse((await runIncremental(builder, source, since)).text);
        await applier.applyIncrementalSnapshot(payload);
        return payload;
    }

    const rowsOf = async (db) => (await db.doQuery(
        'SELECT action_index, type_id, id FROM mappings_files ORDER BY action_index, type_id, id', [], undefined, { rethrow: true }))
        .map(r => [Number(r.action_index), Number(r.type_id), Number(r.id)]);

    async function assertSame(expected, label) {
        assert.deepStrictEqual(await rowsOf(source), expected, label + ': source rows');
        assert.deepStrictEqual(await rowsOf(replica), expected, label + ': replica rows');
    }

    // Block 1 issues two tokens and block 2 carries the file, both already streamed.
    async function seedAndStream() {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await issue(2, 1, 'BETA');
        await block(2);
        await file(3, 2);
        await stream(1);
        await stream(2);
    }

    // ── Live stream ─────────────────────────────────────────────────

    it('streams the row with the block of a link mined one block after the file', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await assertSame([[3, 1, 11]], 'later link');
    });

    it('keeps one row when the file and its link share a block', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await file(2, 1);
        await link(3, 1, 2, 1);
        const event = await stream(1);
        assert.strictEqual(event.data.mappings_files.length, 1);
        await assertSame([[2, 1, 11]], 'same block');
    });

    it('sends nothing extra for a block without a link', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await file(5, 4);
        const event = await stream(4);
        assert.strictEqual(event.data.mappings_files, undefined);
        assert.strictEqual(event.linked_files, undefined);
    });

    it('holds both rows when a later link ties the file to a second token', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await link(5, 4, 3, 2);
        await stream(4);
        await assertSame([[3, 1, 11], [3, 1, 12]], 'second token');
    });

    it('does not double the row when the same pair is linked twice', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await link(5, 4, 1, 3);
        await stream(4);
        await assertSame([[3, 1, 11]], 'repeated link');
    });

    it('does not double the row when the source is ahead of the streamed block', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await block(2);
        await file(2, 2);
        await block(3);
        await link(3, 3, 2, 1);
        for (const height of [1, 2, 3]) await stream(height);
        await assertSame([[2, 1, 11]], 'lagging stream');
    });

    it('ends equal when the link block is taken back and the link is mined again', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await takeBackSource(3);
        await rollback.rollback(3);
        assert.deepStrictEqual(await rowsOf(replica), await rowsOf(source), 'after the block was taken back');
        await block(3);
        await stream(3);
        await block(4);
        await link(4, 4, 3, 1);
        await stream(4);
        await assertSame([[3, 1, 11]], 'mined again');
    });

    it('ends equal when the file block is taken back together with the link', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await takeBackSource(2);
        await rollback.rollback(2);
        await assertSame([], 'file taken back');
        await block(2);
        await issue(3, 2, 'BETA');
        await stream(2);
        await block(3);
        await file(4, 3);
        await link(5, 3, 4, 2);
        await stream(3);
        await assertSame([[4, 1, 12]], 'file mined again');
    });

    it('keeps the linked row out of the rows a copy inserts as they are', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        const event = await stream(3);
        assert.strictEqual(event.data.mappings_files, undefined);
        assert.deepStrictEqual(event.linked_files.mappings_files.map(r => Number(r.action_index)), [3]);
    });

    it('sends no row for a link on another chain that names a local file number', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await writes('INSERT INTO index_coins (id, coin) VALUES (2, ?)', ['DOGE']);
        await block(4);
        for (const [index, coin1, coin2] of [[5, 2, 2], [6, 1, 2], [7, 2, 1]]) {
            await action(index, 4, 'LINK');
            await writes('INSERT INTO links (action_index, coin1_id, coin1_action_index, coin2_id, coin2_action_index, status_id) ' +
                'VALUES (?, ?, 3, ?, 1, 1)', [index, coin1, coin2]);
        }
        assert.strictEqual((await stream(4)).linked_files, undefined);
        await assertSame([[3, 1, 11]], 'foreign links');
    });

    it('answers the question from indexes, and runs no part of it once per row', async function () {
        const values = (n, row) => Array.from({ length: n }, (_, i) => row(i + 1)).join(',');
        await writes('INSERT INTO mappings_files (action_index, type_id, id) VALUES ' + values(5000, i => '(' + i + ',1,11)'), []);
        await writes('INSERT INTO links (action_index, coin1_id, coin1_action_index, coin2_id, coin2_action_index, status_id) VALUES ' +
            values(5000, i => '(' + (10000 + i) + ',1,' + i + ',1,1,1)'), []);
        await writes('ANALYZE TABLE links, mappings_files, index_coins', []);
        const explainer = { doQuery: (sql, args) => source.doQuery('EXPLAIN ' + sql, args, undefined, { rethrow: true }) };
        const ask = source.findLinkedFileMappingsBelow;
        for (const last of [14990, null]) {
            const plan = await ask.call(explainer, 14980, last, 14980, 'BTC');
            assert.deepStrictEqual(plan.filter(s => /DEPENDENT/.test(s.select_type)), []);
            assert.strictEqual(plan.find(s => s.table === 'm').key, 'action_index');
            assert.deepStrictEqual(plan.filter(s => s.table === 'l').map(s => s.type), ['range', 'range']);
        }
    });

    // ── Catch-up and a fresh copy ───────────────────────────────────

    it('carries the row in a catch-up that starts after the file block', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await block(4);
        await file(5, 4);
        await link(6, 4, 5, 2);
        const payload = await catchUp(3);
        assert.deepStrictEqual(payload.tables.mappings_files.map(r => Number(r.action_index)), [5], 'ordinary rows');
        assert.deepStrictEqual(payload.linked_files.mappings_files.map(r => Number(r.action_index)), [3], 'linked rows');
        await assertSame([[3, 1, 11], [5, 1, 12]], 'catch-up');
    });

    it('gives a fresh copy every row once', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await block(2);
        await file(2, 2);
        await block(3);
        await link(3, 3, 2, 1);
        await catchUp(0);
        await assertSame([[2, 1, 11]], 'fresh copy');
    });

    // ── A copy that missed the row before it was updated ────────────

    // A client at the source tip whose status and repair reads are answered by the
    // real count query and the real snapshot route body of the source.
    function repairingClient(tip) {
        const sync = new ClientSync('bitcoin', 'regtest', replica, applier, rollback, null,
            { SYNC_SOURCES: 'http://source', COMPLETENESS_CHECK_INTERVAL: 1, SNAPSHOT_MAX_CONTENT: 1e8 },
            testDb.util);
        sync.lastAppliedBlock = tip;
        sinon.stub(axios, 'get').callsFake(async (url) => {
            if (url.includes('/status/'))
                return { data: { block_height: tip, table_counts_height: tip,
                    table_counts: { mappings_files: await source.getTableCount('mappings_files') } } };
            const res = await runRepairRoute(url.split('/').pop());
            if (res.status === 200) return { data: res.body };
            throw Object.assign(new Error('HTTP ' + res.status), { response: { status: res.status, data: res.body } });
        });
        return sync;
    }

    async function runRepairRoute(table) {
        const { PassThrough } = require('stream');
        const zlib = require('zlib');
        const res = new PassThrough();
        const out = { status: 200, body: null };
        res.setHeader = () => {};
        res.status = (code) => { out.status = code; return res; };
        res.json = (body) => { out.body = Buffer.from(JSON.stringify(body)); return res; };
        const chunks = [];
        res.on('data', c => chunks.push(c));
        const ended = new Promise(resolve => res.on('end', resolve));
        await builder.streamRepairTable(source, table, res);
        if (out.body === null) {
            await ended;
            out.body = zlib.gunzipSync(Buffer.concat(chunks));
        }
        return out;
    }

    async function sweep(sync, tip) {
        sync._lastCompletenessSweepAt = 0;
        await sync.maybeVerifyCompleteness('http://source', tip);
    }

    it('repairs a copy that missed the row before the update on its second sweep', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        // What a source without the link channel sent for block 3.
        const payload = await poller.buildBlockPayload(3);
        delete payload.linked_files;
        await applier.applyBlock(wire({ ...payload, data: encodeTables(payload.data) }));
        assert.deepStrictEqual(await rowsOf(replica), [], 'the copy starts without the row');

        const sync = repairingClient(3);
        try {
            await sweep(sync, 3);
            assert.deepStrictEqual(await rowsOf(replica), [], 'a first sighting is only recorded');
            await sweep(sync, 3);
            await assertSame([[3, 1, 11]], 'second sweep');
        } finally {
            axios.get.restore();
        }
    });
});
