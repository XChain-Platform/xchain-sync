// Copyright © 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

// How a follower behaves while a fleet carries two schema versions: every payload
// from the other version is refused before a row is written, and a replica (or a
// restored database) without the marker columns gains them from the source DDL.

const assert = require('assert');
const sinon = require('sinon');
const axios = require('axios');
const proxyquire = require('proxyquire');
const { makeTestDatabase } = require('../support/fake_db');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const ClientApplier = require('../../../src/client/applier');
const ClientSync = require('../../../src/client/sync');
const HashVerifier = require('../../../src/client/hash_verifier');
const Utility = require('../../../src/util');

const CURRENT = SCHEMA_VERSION.indexer;
const PREVIOUS = CURRENT - 1;
const PreviousApplier = proxyquire('../../../src/client/applier', {
    '../schema/version': { SCHEMA_VERSION: { ...SCHEMA_VERSION, indexer: PREVIOUS } }
});

const OLD_COLUMNS = ['action_index', 'section_index', 'version', 'block_merkle_version'];
const OLD_ROW = { action_index: 41, section_index: 0, version: 4, block_merkle_version: 1 };
const MARKED_ROW = { ...OLD_ROW, action_index: 42, supersedes_from: 100, rules_digest: 'ab'.repeat(32) };
const OLD_DDL = 'CREATE TABLE `anchor_actions` (\n' +
    '  `action_index` bigint(20) unsigned NOT NULL,\n' +
    '  `section_index` tinyint(3) unsigned NOT NULL DEFAULT 0,\n' +
    '  `version` tinyint(3) unsigned NOT NULL,\n' +
    '  `block_merkle_version` tinyint(3) unsigned DEFAULT NULL,\n' +
    '  UNIQUE KEY `action_section` (`action_index`,`section_index`)\n' +
    ') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4';
const NEW_DDL = OLD_DDL.replace('  UNIQUE KEY',
    '  `supersedes_from` bigint(20) unsigned DEFAULT NULL,\n' +
    '  `rules_digest` char(64) DEFAULT NULL,\n  UNIQUE KEY');

function unknownColumn(name){
    return Object.assign(new Error('Unknown column ' + name), { errno: 1054 });
}

// Models one existing anchor_actions table: its columns, its rows and the ALTERs it takes.
function agedReplica(db){
    const state = { columns: new Set(OLD_COLUMNS), rows: [{ ...OLD_ROW }], ddl: [] };
    const query = async (sql, params) => {
        if(/information_schema\.tables/i.test(sql)) return [{ table_name: 'anchor_actions' }];
        if(/information_schema\.columns/i.test(sql))
            return [...state.columns].map(name => ({ COLUMN_NAME: name }));
        if(/^ALTER TABLE `anchor_actions` /.test(sql)){
            state.ddl.push(sql);
            for(const add of sql.matchAll(/ADD COLUMN `(\w+)`/g)) state.columns.add(add[1]);
            return [];
        }
        const insert = /^INSERT INTO `anchor_actions` \(([^)]+)\) VALUES/.exec(sql);
        assert.ok(insert, 'unexpected query: ' + sql);
        const names = insert[1].split(',').map(name => name.trim().replace(/`/g, ''));
        for(const name of names) if(!state.columns.has(name)) throw unknownColumn(name);
        state.rows.push(Object.fromEntries(names.map((name, i) => [name, params[i]])));
        return { affectedRows: 1 };
    };
    sinon.stub(db, 'doQuery').callsFake(query);
    sinon.stub(db, 'doQueryStrict').callsFake(query);
    return state;
}

function refusingDb(){
    return {
        dbType: 'indexer',
        beginTransaction: sinon.stub().resolves(),
        rollbackTransaction: sinon.stub().resolves(),
        deleteAllRows: sinon.stub().resolves(),
        insertRowValues: sinon.stub().resolves()
    };
}

async function assertAllChannelsRefuse(Applier, clientVersion, serverVersion){
    const db = refusingDb();
    const applier = new Applier(db, new Utility(), 'BTC', 'regtest');
    const stamp = { schema_version: serverVersion };
    const tables = { anchor_actions: [MARKED_ROW] };
    const mismatch = new RegExp('Schema version mismatch: server=' + serverVersion + ' client=' + clientVersion);
    await assert.rejects(applier.applyFullSnapshot({ ...stamp, block_height: 10, tables }), mismatch);
    await assert.rejects(
        applier.applyIncrementalSnapshot({ ...stamp, block_height: 10, since_block: 9, tables }), mismatch);
    await assert.rejects(applier.applyBlock({ ...stamp, block_index: 10, data: tables }), mismatch);
    assert.strictEqual(db.beginTransaction.callCount, 0);
    assert.strictEqual(db.deleteAllRows.callCount, 0);
    assert.strictEqual(db.insertRowValues.callCount, 0);
}

describe('Anchor supersession rollout: mixed schema versions @regression', function(){
    beforeEach(function(){ sinon.stub(console, 'log'); sinon.stub(console, 'error'); });
    afterEach(function(){ sinon.restore(); });

    it('an older follower refuses every payload of a newer source and writes nothing', async function(){
        await assertAllChannelsRefuse(PreviousApplier, PREVIOUS, CURRENT);
    });

    it('a newer follower refuses every payload of an older source and writes nothing', async function(){
        await assertAllChannelsRefuse(ClientApplier, CURRENT, PREVIOUS);
    });
});

describe('Anchor supersession rollout: a database from before the bump @regression', function(){
    let db, replica, applier, sync, schema;

    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        const util = new Utility();
        db = makeTestDatabase('replica_db', 'u', 'p', util, 'indexer');
        replica = agedReplica(db);
        applier = new ClientApplier(db, util, 'BTC', 'regtest');
        sync = new ClientSync('BTC', 'regtest', db, applier, {}, new HashVerifier(),
            { SYNC_SOURCES: 'http://a:3006' }, util);
        schema = sinon.stub(axios, 'get');
    });

    afterEach(async function(){ sinon.restore(); await db.close(); });

    it('gains both columns from the source DDL, keeps its rows and then stores a marker', async function(){
        schema.resolves({ data: { tables: { anchor_actions: NEW_DDL } } });
        await sync.fetchAndApplySchema('http://a:3006');
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(replica.ddl.length, 2);
        assert.deepStrictEqual(replica.rows, [OLD_ROW]);
        await applier.insertRows('anchor_actions', [MARKED_ROW]);
        assert.deepStrictEqual(replica.rows, [OLD_ROW, MARKED_ROW]);
        await sync.fetchAndApplySchema('http://a:3006');
        assert.strictEqual(replica.ddl.length, 2, 'a second refresh is idle');
    });

    it('recovers a running follower whose source migrated after it started', async function(){
        schema.resolves({ data: { tables: { anchor_actions: NEW_DDL } } });
        const failure = await applier.insertRows('anchor_actions', [MARKED_ROW]).then(() => null, e => e);
        assert.strictEqual(failure && failure.errno, 1054);
        assert.deepStrictEqual(replica.rows, [OLD_ROW]);
        assert.strictEqual(await sync.healSchemaIfStale(failure), true);
        await applier.insertRows('anchor_actions', [MARKED_ROW]);
        assert.deepStrictEqual(replica.rows, [OLD_ROW, MARKED_ROW]);
    });

    it('stays unchanged and applies rows while the source database has not migrated', async function(){
        schema.resolves({ data: { tables: { anchor_actions: OLD_DDL } } });
        await sync.fetchAndApplySchema('http://a:3006');
        assert.deepStrictEqual(replica.ddl, []);
        const row = { ...OLD_ROW, action_index: 43 };
        await applier.insertRows('anchor_actions', [row]);
        assert.deepStrictEqual(replica.rows, [OLD_ROW, row]);
    });
});
