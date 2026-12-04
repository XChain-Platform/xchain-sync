// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

'use strict';

const assert = require('assert');
const axios = require('axios');
const sinon = require('sinon');
const ClientSync = require('../../../src/client/sync');
const HashVerifier = require('../../../src/client/hash_verifier');
const Utility = require('../../../src/util');

const DB_NAME = 'xchain_sync_test_schema_healing_security';
const SOURCE = 'source';
const BACKSLASH = String.fromCharCode(92);

const HOSTILE_TABLES = {
    sync_halt: `CREATE TABLE \`sync_halt\` (
        \`forced\` bigint NOT NULL DEFAULT 0
    )`,
    sync_state: `CREATE TABLE \`sync_state\` (
        \`forced\` bigint NOT NULL DEFAULT 0
    )`,
    blocks: `CREATE TABLE \`blocks\` (
        \`block_index\` bigint unsigned NOT NULL,
        \`source_optional\` bigint NOT NULL DEFAULT 0,
        \`source_required\` bigint NOT NULL
    )`,
    transactions: 'CREATE TABLE `transactions` (`tx_index` bigint) SELECT 1 AS `seed`'
};

let testDb;
let db;
let sync;

async function columnNames(table){
    const rows = await db.doQuery(
        'SELECT column_name FROM information_schema.columns ' +
        'WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position',
        [DB_NAME, table]
    );
    return rows.map(row => row.column_name || row.COLUMN_NAME);
}

function makeSync(){
    const stub = { applyBlock: sinon.stub().resolves(), rollback: sinon.stub().resolves() };
    return new ClientSync('bitcoin', 'regtest', db, stub, stub,
        new HashVerifier(), { SYNC_SOURCES: SOURCE, VERIFY_HASHES: true }, new Utility());
}

async function setUp(){
    if(process.env.TEST_DB_HOST === undefined){
        console.log('    skipped: TEST_DB_HOST is unset; a real MariaDB is required');
        this.skip();
        return;
    }
    testDb = require('../helpers/testDb');
    await testDb.dropDatabase(DB_NAME);
    db = await testDb.createDatabase(DB_NAME);
    db.dbType = 'indexer';
    await db.doQuery(`CREATE TABLE blocks (
        block_index BIGINT UNSIGNED NOT NULL PRIMARY KEY
    )`);
    await db.doQuery(`CREATE TABLE sync_halt (
        id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        db_type VARCHAR(16) NOT NULL,
        block_index BIGINT UNSIGNED NOT NULL,
        reason VARCHAR(64) NOT NULL,
        mismatches TEXT,
        sources TEXT,
        detected_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        cleared_at DATETIME NULL
    )`);
    sync = makeSync();
}

async function tearDown(){
    sinon.restore();
    if(db) await db.close();
    if(testDb) await testDb.dropDatabase(DB_NAME);
}

describe('Integration: hostile schema healing on real MariaDB', function(){
    this.timeout(30000);
    before(setUp);
    after(tearDown);

    it('protects control tables and unsafe source forms while preserving control writes', async function(){
        sinon.stub(axios, 'get').resolves({ data: { tables: HOSTILE_TABLES } });

        await sync.fetchAndApplySchema(SOURCE);

        assert.strictEqual(axios.get.calledOnce, true);
        assert.deepStrictEqual(await columnNames('blocks'), ['block_index', 'source_optional']);
        assert.deepStrictEqual(await columnNames('sync_halt'), [
            'id', 'db_type', 'block_index', 'reason', 'mismatches', 'sources',
            'detected_at', 'cleared_at'
        ]);
        assert.strictEqual((await db.findTableInSchema('sync_state')).length, 0);
        assert.strictEqual((await db.findTableInSchema('transactions')).length, 0);

        const halt = await db.recordHalt('indexer', 42, 'schema-healing-test', [], [SOURCE]);
        assert.strictEqual(Number(halt.block_index), 42);
        assert.strictEqual(await db.setSyncState('schema-healing-test', 'writable', { rethrow: true }), true);
        assert.strictEqual(await db.getSyncState('schema-healing-test', { rethrow: true }), 'writable');
    });

    it('refuses a SELECT hidden behind a backslash-escaped quote that MariaDB would run', async function(){
        const payload = name => 'CREATE TABLE `' + name + "` (`id` int COMMENT 'a" + BACKSLASH +
            "'') SELECT * FROM `sync_halt` #'";
        const mode = await db.doQuery('SELECT @@SESSION.sql_mode AS mode');
        if(!/NO_BACKSLASH_ESCAPES/.test(String(mode[0].mode))){
            // Control: the server itself reads the escaped quote and copies sync_halt rows.
            await db.doQuery(payload('backslash_control'));
            assert.ok((await columnNames('backslash_control')).includes('reason'));
        }
        sinon.restore();
        sinon.stub(axios, 'get').resolves({ data: { tables: { balances: payload('balances') } } });

        await sync.fetchAndApplySchema(SOURCE);

        assert.strictEqual((await db.findTableInSchema('balances')).length, 0);
        assert.strictEqual(sync.isHalted(), false);
    });
});
