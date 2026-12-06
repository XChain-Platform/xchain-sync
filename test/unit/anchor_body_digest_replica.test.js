// Copyright © 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const assert = require('assert');
const sinon = require('sinon');
const { makeTestDatabase } = require('./support/fake_db');
const ClientApplier = require('../../src/client/applier');
const BlockHasher = require('../../src/client/block_hasher');
const Utility = require('../../src/util');
const replicatedTables = require('../../src/schema/replicated_tables');

const ROW = { action_index: 41, section_index: 0, version: 1, match_batch_seq: 7 };
const DIGEST = 'ab'.repeat(32);

function agedReplica(db){
    const columns = new Map(Object.keys(ROW).map(key => [key, 'existing']));
    const rows = [];
    const ddl = [];
    sinon.stub(db, 'doQuery').callsFake(async (sql, params) => {
        if(/information_schema\.tables/i.test(sql))
            return params[1] === 'anchor_actions' ? [{ table_name: 'anchor_actions' }] : [];
        if(/information_schema\.columns/i.test(sql))
            return params[1] === 'anchor_actions' && columns.has(params[2])
                ? [{ COLUMN_NAME: params[2] }] : [];
        const add = /^ALTER TABLE `anchor_actions` ADD COLUMN IF NOT EXISTS `(\w+)` (.+)$/.exec(sql);
        if(add){
            ddl.push(sql);
            if(!columns.has(add[1])) columns.set(add[1], add[2]);
            return [];
        }
        const insert = /^INSERT INTO `anchor_actions` \(([^)]+)\) VALUES/.exec(sql);
        assert.ok(insert, 'unexpected query: ' + sql);
        const names = insert[1].split(',').map(name => name.trim().replace(/`/g, ''));
        for(const name of names){
            if(!columns.has(name)){
                const error = new Error('Unknown column ' + name);
                error.errno = 1054;
                throw error;
            }
        }
        for(let offset = 0; offset < params.length; offset += names.length){
            const row = Object.fromEntries([...columns.keys()].map(name => [name, null]));
            names.forEach((name, index) => { row[name] = params[offset + index]; });
            rows.push(row);
        }
        return { affectedRows: params.length / names.length };
    });
    return { columns, rows, ddl };
}

describe('Archive body digest replica compatibility', function(){
    let db, replica, applier;

    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        const util = new Utility();
        db = makeTestDatabase('replica_db', 'u', 'p', util, 'indexer');
        sinon.stub(db, 'resetAutoIncrementToMax').resolves();
        replica = agedReplica(db);
        applier = new ClientApplier(db, util, 'BTC', 'regtest');
    });

    afterEach(async function(){ sinon.restore(); await db.close(); });

    it('adds nullable VARCHAR(64) through startup drift healing and is idle on restart', async function(){
        assert.ok(!replica.columns.has('body_sha256'));
        await db.ensureReplicatedColumns();
        assert.strictEqual(replica.columns.get('body_sha256'),
            'VARCHAR(64) DEFAULT NULL AFTER `block_index_doge`');
        assert.strictEqual(replica.ddl.length, 1);
        await db.ensureReplicatedColumns();
        assert.strictEqual(replica.ddl.length, 1);
    });

    it('reproduces errno 1054 for a digest-bearing row on an unhealed replica', async function(){
        await assert.rejects(applier.insertRows('anchor_actions', [{ ...ROW, body_sha256: DIGEST }]),
            { errno: 1054 });
        assert.strictEqual(replica.rows.length, 0);
    });

    it('inserts and preserves a digest-bearing indexer row after drift healing', async function(){
        await db.ensureReplicatedColumns();
        const row = { ...ROW, body_sha256: DIGEST };
        await applier.insertRows('anchor_actions', [row]);
        assert.deepStrictEqual(replica.rows, [row]);
    });

    it('inserts an old indexer row without the digest after drift healing', async function(){
        await db.ensureReplicatedColumns();
        await applier.insertRows('anchor_actions', [ROW]);
        assert.deepStrictEqual(replica.rows, [{ ...ROW, body_sha256: null }]);
    });
});

describe('Archive body digest content parity', function(){
    const hasher = new BlockHasher(null, new Utility());

    for(const value of [null, DIGEST, 'cd'.repeat(32)]){
        it('keeps the anchor content digest unchanged with body_sha256=' + String(value), function(){
            assert.strictEqual(hasher.contentDigest('anchor_actions', [ROW]),
                hasher.contentDigest('anchor_actions', [{ ...ROW, body_sha256: value }]));
        });
    }

    it('uses the same exclusion through the block content-checksum plan', async function(){
        const step = replicatedTables.contentParityPlan('indexer').find(item => item.table === 'anchor_actions');
        assert.ok(step.excludedColumns.includes('body_sha256'));
        const db = {
            listExistingTables: async () => new Set(['anchor_actions']),
            getContentWindowRows: async () => [ROW]
        };
        const blockHasher = new BlockHasher(db, new Utility());
        const before = await blockHasher.computeTableContentChecksums(100, { dbType: 'indexer' });
        db.getContentWindowRows = async () => [{ ...ROW, body_sha256: DIGEST }];
        const after = await blockHasher.computeTableContentChecksums(100, { dbType: 'indexer' });
        assert.ok(before.tables.anchor_actions);
        assert.deepStrictEqual(after, before);
    });

    it('still detects changed anchor content outside the exclusion', function(){
        assert.notStrictEqual(hasher.contentDigest('anchor_actions', [ROW]),
            hasher.contentDigest('anchor_actions', [{ ...ROW, match_batch_seq: 8, body_sha256: DIGEST }]));
    });

    it('does not exclude body_sha256 from unrelated tables', function(){
        assert.notStrictEqual(hasher.contentDigest('sends', [ROW]),
            hasher.contentDigest('sends', [{ ...ROW, body_sha256: DIGEST }]));
    });
});
