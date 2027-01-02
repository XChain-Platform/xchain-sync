// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Pins which file numbers the replica takes, and that a refused one writes nothing.

const assert = require('assert');
const sinon = require('sinon');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const { encodeTables, bigIntReplacer, bigIntTypeCast } = require('../../../src/util/wire_codec');
const { OLDER, makeReplica } = require('./helpers/linked_file_rows_suite');

let applier, db;

function registerRefusedValueTests() {
    const WRONG = [undefined, null, true, false, {}, { a: 1 }, { __xbin__: 'Nw==' }, [], [7], 1.5, -1, NaN, Infinity,
        2 ** 53, '', ' ', '1 or 1', '07', '00', '+7', '-7', ' 7', '7 ', '7\n', '7.0', '1e3', '0x7', '٧', 'abc',
        '18446744073709551616', '100000000000000000000'];
    for (const value of WRONG) {
        const label = typeof value + ' ' + (typeof value === 'number' ? String(value) : JSON.stringify(value));
        it('refuses ' + label + ' as the file, in the first row and in a later one, before anything is written', async function () {
            const bad = { action_index: value, type_id: 1, id: 13 };
            const many = Array.from({ length: 600 }, (_, i) => ({ action_index: i, type_id: 1, id: 1 }));
            for (const rows of [[bad], [bad, ...OLDER], [...OLDER, bad], [...many, bad]])
                await assert.rejects(applier.applyLinkedFiles({ mappings_files: rows }), /missing its action_index/);
            assert.strictEqual(db.deleteRowsByKeyValues.called || db.insertRowValues.called, false);
        });
    }
}

function registerTakenValueTests() {
    it('takes the file as a number or as its plain decimal text, and both as one file', async function () {
        const rows = [7, '7', 0, '0', Number.MAX_SAFE_INTEGER, '9007199254740991', '9007199254740993', '18446744073709551615']
            .map((action_index, i) => ({ action_index, type_id: 1, id: i + 1 }));
        await applier.applyLinkedFiles({ mappings_files: rows });
        assert.strictEqual(db.deleteRowsByKeyValues.callCount, 1);
        assert.deepStrictEqual(db.deleteRowsByKeyValues.firstCall.args[2].map(String),
            ['7', '0', '9007199254740991', '9007199254740993', '18446744073709551615']);
        assert.strictEqual(db.insertRowValues.firstCall.args[2], rows.length);
    });

    it('takes every value the source reads from the column, in the form it sends it', async function () {
        const read = (text) => bigIntTypeCast({ type: 'BIGINT', string: () => text });
        const texts = ['0', '7', '9007199254740991', '9007199254740992', '9007199254740993', '18446744073709551615'];
        const rows = JSON.parse(JSON.stringify(encodeTables({ mappings_files: texts.map(text => ({ action_index: read(text), type_id: 1, id: 1 })) }),
            bigIntReplacer)).mappings_files;
        assert.deepStrictEqual(rows.map(r => typeof r.action_index), ['number', 'number', 'number', 'string', 'string', 'string']);
        await applier.applyLinkedFiles({ mappings_files: rows });
        assert.deepStrictEqual(db.deleteRowsByKeyValues.firstCall.args[2].map(String), texts);
    });
}

function registerRollBackTest() {
    it('rolls back a live block and a catch-up that carry a refused row, and commits neither', async function () {
        db.getBlockHashRow = sinon.stub().resolves(null);
        db.beginTransaction = sinon.stub().resolves();
        db.commitTransaction = sinon.stub().resolves(true);
        db.rollbackTransaction = sinon.stub().resolves(true);
        const linked_files = { mappings_files: [...OLDER, { action_index: true, type_id: 1, id: 13 }] };
        const schema_version = SCHEMA_VERSION.indexer;
        await assert.rejects(applier.applyBlock({ block_index: 5, schema_version, data: {}, linked_files }), /missing its action_index/);
        await assert.rejects(applier.applyIncrementalSnapshot({ since_block: 4, block_height: 5, schema_version, tables: {}, linked_files }),
            /missing its action_index/);
        assert.deepStrictEqual([db.beginTransaction.callCount, db.rollbackTransaction.callCount, db.commitTransaction.callCount], [2, 2, 0]);
        assert.strictEqual(db.deleteRowsByKeyValues.called || db.insertRowValues.called, false);
    });
}

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

    describe('the replica write', function () {
        beforeEach(function () { ({ db, applier } = makeReplica()); });

        registerRefusedValueTests();
        registerTakenValueTests();
        registerRollBackTest();
    });
});
