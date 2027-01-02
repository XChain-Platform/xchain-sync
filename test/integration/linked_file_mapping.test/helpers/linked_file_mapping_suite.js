// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Provides the source and replica databases, the source chain and the two channels
// of the linked file tests. One part of linked_file_mapping.test.
//
// A LINK that ties an older FILE to a token makes the indexer write a mappings_files
// row under the FILE's action_index, so the row belongs to an earlier block than the
// one that wrote it. These tests run the indexer's own writer on a real source
// database, move blocks through the real payload builder, snapshot builder and
// applier, and require the replica to hold exactly the source's rows.

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const sinon = require('sinon');
const testDb = require('../../helpers/testDb');
const { runIncremental } = require('../../incremental_window.test/helpers/snapshot_run');
const Database = require('../../../../src/db');
const ServerPoller = require('../../../../src/server/poller');
const SnapshotBuilder = require('../../../../src/server/snapshot_builder');
const ClientApplier = require('../../../../src/client/applier');
const ClientRollback = require('../../../../src/client/rollback');
const { encodeTables, bigIntReplacer } = require('../../../../src/util/wire_codec');

const SQL_DIR = process.env.XCHAIN_INDEXER_SQL_PATH
    || path.join(__dirname, '..', '..', '..', '..', '..', 'xchain-indexer', 'src', 'sql');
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

const TABLES = ['blocks', 'actions', 'issues', 'files', 'links', 'mappings_files',
    'index_actions', 'index_tickers', 'index_statuses', 'index_coins'];

let source, replica, mapper, poller, builder, applier, rollback, writes;

// Create both databases once per file, or skip when the indexer is not beside this repo.
function registerDatabaseHooks() {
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
}

// Empty both databases, seed the lookup rows and hand the fresh state to the caller.
function registerStateHook(assignState) {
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
        assignState({ source, replica, poller, builder, applier, rollback, writes });
    });
}

// Register every hook of the suite; each file calls it once inside its describe.
function registerLinkedFileHooks(assignState = () => {}) {
    registerDatabaseHooks();
    registerStateHook(assignState);
}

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

module.exports = {
    testDb, wire, registerLinkedFileHooks,
    block, action, issue, file, link, takeBackSource,
    stream, catchUp, rowsOf, assertSame, seedAndStream
};
