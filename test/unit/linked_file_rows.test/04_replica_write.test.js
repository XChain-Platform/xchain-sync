// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Pins how the replica writes rows it may already hold, and which tables it takes.

const assert = require('assert');
const sinon = require('sinon');
const { allowedTables } = require('../../../src/client/apply_table_policy');
const { OLDER, makeReplica } = require('./helpers/linked_file_rows_suite');

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

    describe('the replica write', function () {
        let applier, db;

        beforeEach(function () { ({ db, applier } = makeReplica()); });

        it('clears the held rows of the named file and writes the carried set, id column included', async function () {
            await applier.applyLinkedFiles({ mappings_files: OLDER });
            assert.deepStrictEqual(db.deleteRowsByKeyValues.args, [['mappings_files', 'action_index', [7]]]);
            assert.deepStrictEqual(db.insertRowValues.firstCall.args,
                ['mappings_files', ['action_index', 'type_id', 'id'], 2, [7, 1, 11, 7, 1, 12], false, false]);
            assert.ok(db.deleteRowsByKeyValues.calledBefore(db.insertRowValues));
        });

        it('clears a file once when its rows span insertion batches', async function () {
            await applier.applyLinkedFiles({ mappings_files: Array.from({ length: 231 }, (_, i) => ({ action_index: 7, type_id: 1, id: i + 1 })) });
            assert.strictEqual(db.deleteRowsByKeyValues.callCount, 1);
            assert.deepStrictEqual(db.insertRowValues.args.map(a => a[2]), [100, 100, 31]);
        });

        it('writes ordinary rows without a delete', async function () {
            await applier.insertRows('mappings_files', OLDER);
            assert.strictEqual(db.deleteRowsByKeyValues.called, false);
            assert.strictEqual(db.insertRowValues.callCount, 1);
        });

        it('does nothing for a payload without the field', async function () {
            await applier.applyLinkedFiles(undefined);
            assert.strictEqual(db.deleteRowsByKeyValues.called || db.insertRowValues.called, false);
        });

        it('refuses a row without its file, and any other table, before anything is written', async function () {
            await assert.rejects(applier.applyLinkedFiles({ mappings_files: [{ type_id: 1, id: 11 }] }), /missing its action_index/);
            await assert.rejects(applier.applyLinkedFiles({ mappings_files: OLDER, actions: [{ action_index: 1 }] }), /Rejected/);
            assert.strictEqual(db.deleteRowsByKeyValues.called || db.insertRowValues.called, false);
        });
    });

    it('allows one table in the field, and none for a decoder', function () {
        assert.deepStrictEqual([...allowedTables('linked_files', 'indexer')], ['mappings_files']);
        assert.deepStrictEqual([...allowedTables('linked_files', 'decoder')], []);
    });
});
