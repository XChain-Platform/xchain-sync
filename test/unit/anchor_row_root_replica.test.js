'use strict';

// Copyright © 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

const assert = require('assert');
const ClientApplier = require('../../src/client/applier');
const lifecycle = require('../../src/table_lifecycle');
const replicatedTables = require('../../src/schema/replicated_tables');
const { chunkedArchiveHeadPredicate } = require('../../src/consensus/archive_head_pick');

const ROOT = 'ab'.repeat(32);

describe('Archive row-root replica support', function(){
    it('applies root fields carried only by a later bundle section', async function(){
        const writes = [];
        const db = {
            dbType: 'indexer',
            insertRowValues: async (...args) => { writes.push(args); }
        };
        const applier = new ClientApplier(db, {}, 'BTC', 'regtest');
        const checkpoint = { action_index: 41, section_index: 0, version: 3, chain: 'BTC' };
        const archive = {
            action_index: 41,
            section_index: 1,
            version: 3,
            chain: null,
            match_batch_seq: 7,
            match_count: 1,
            row_root: ROOT,
            row_count: 2,
            batch_crc32: null,
            batch_total_chunks: null
        };

        await applier.insertRows('anchor_actions', [checkpoint, archive]);

        assert.strictEqual(writes.length, 1);
        const columns = writes[0][1];
        const args = writes[0][3];
        assert.ok(columns.includes('row_root'));
        assert.ok(columns.includes('row_count'));
        assert.strictEqual(args[columns.indexOf('row_root')], null);
        assert.strictEqual(args[columns.length + columns.indexOf('row_root')], ROOT);
        assert.strictEqual(args[columns.length + columns.indexOf('row_count')], 2);
    });

    it('admits root mirror DDL without adding mirror data to sync or hash coverage', function(){
        const schemaTables = replicatedTables.getSchemaHealingTables('indexer');
        const streamed = replicatedTables.getReplicatedTables('indexer');
        const parity = replicatedTables.contentParityPlan('indexer').map(row => row.table);

        for(const table of replicatedTables.ANCHOR_ROOT_SCHEMA_TABLES){
            assert.ok(schemaTables.includes(table), table + ' DDL is not admitted');
            assert.ok(!streamed.includes(table), table + ' must not ride sync payloads');
            assert.ok(!parity.includes(table), table + ' must not enter content parity');
            assert.strictEqual(lifecycle.entry(table).replication, 'hub-mirror');
            assert.deepStrictEqual(lifecycle.entry(table).hashed.classes, []);
        }
    });

    it('keeps root heads out of every continuation-only join', function(){
        assert.strictEqual(chunkedArchiveHeadPredicate('head'), 'head.row_root IS NULL');
    });
});
