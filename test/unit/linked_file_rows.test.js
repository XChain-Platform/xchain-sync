// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// The mappings_files row of a LINK sits under the older FILE's action_index. These
// tests pin what each side does about it without a database: the field the rows travel
// in, what it costs, and how the replica writes a row it may already hold.
// test/integration/linked_file_mapping.test.js proves the same on a real one.

const assert = require('assert');
const sinon = require('sinon');
const ServerPoller = require('../../src/server/poller');
const SnapshotBuilder = require('../../src/server/snapshot_builder');
const BlockBroadcaster = require('../../src/server/block_broadcaster');
const ClientApplier = require('../../src/client/applier');
const { allowedTables } = require('../../src/client/apply_table_policy');
const { SCHEMA_VERSION } = require('../../src/schema/version');
const { encodeTables, bigIntReplacer, bigIntTypeCast } = require('../../src/util/wire_codec');
const { withDbMixins } = require('../helpers/db_mixins.js');
const Utility = require('../../src/util');

const LINK = { action_index: 41, coin1_id: 1, coin1_action_index: 7, coin2_id: 1, coin2_action_index: 3, status_id: 1 };
const OLDER = [{ action_index: 7, type_id: 1, id: 11 }, { action_index: 7, type_id: 1, id: 12 }];
const fault = (errno) => Object.assign(new Error('e' + errno), { errno });

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

    describe('the live payload', function () {
        let poller, reads;
        const block = (data) => ({ data: { actions: [{ action_index: 40 }, { action_index: 41 }, { action_index: 42 }], ...data } });

        beforeEach(function () {
            reads = [];
            const db = withDbMixins({
                doQuery: sinon.stub().callsFake(async (sql, args) => {
                    reads.push({ sql, args });
                    return OLDER;
                })
            });
            poller = new ServerPoller('bitcoin', 'regtest', db, null, null, {}, new Utility());
            // The step under test hands the payload to the rest of the chain.
            sinon.stub(poller, 'addCooldownPayloadRows').callsFake(async (payload) => payload);
        });

        it('carries the rows beside the ordinary ones, never among them', async function () {
            const own = [{ action_index: 41, type_id: 1, id: 13 }];
            const payload = await poller.addLinkedFilePayloadRows(block({ links: [LINK], mappings_files: own }), 5);
            assert.deepStrictEqual(payload.linked_files, { mappings_files: OLDER });
            assert.deepStrictEqual(payload.data.mappings_files, own);
        });

        it('asks for files below the block, over the block\'s own actions and coin', async function () {
            await poller.addLinkedFilePayloadRows(block({ links: [LINK] }), 5);
            assert.strictEqual(reads.length, 1);
            assert.deepStrictEqual(reads[0].args, ['40', '42', '40', 'BTC', '40', '42', '40', 'BTC']);
            assert.ok(!/ IN \(/.test(reads[0].sql), reads[0].sql);
        });

        it('keeps one read however many links the block holds', async function () {
            const links = Array.from({ length: 200 }, (_, i) => ({ ...LINK, action_index: 100 + i, coin1_action_index: i }));
            await poller.addLinkedFilePayloadRows({ data: { links } }, 5);
            assert.strictEqual(reads.length, 1);
        });

        it('reads nothing and adds no field for a block without a link', async function () {
            const payload = await poller.addLinkedFilePayloadRows(block({ files: [{ action_index: 41 }] }), 5);
            assert.strictEqual(reads.length, 0);
            assert.strictEqual('linked_files' in payload, false);
        });

        it('adds no field when the links name no older file', async function () {
            poller.db.doQuery.resolves([]);
            const payload = await poller.addLinkedFilePayloadRows(block({ links: [LINK] }), 5);
            assert.strictEqual('linked_files' in payload, false);
        });

        it('skips a missing table and rethrows any other fault', async function () {
            poller.db.doQuery.rejects(fault(1146));
            const payload = await poller.addLinkedFilePayloadRows(block({ links: [LINK] }), 5);
            assert.strictEqual('linked_files' in payload, false);
            poller.db.doQuery.rejects(fault(1205));
            await assert.rejects(poller.addLinkedFilePayloadRows(block({ links: [LINK] }), 5), /e1205/);
        });
    });

    describe('the broadcast', function () {
        const messages = (mode) => {
            const caster = new BlockBroadcaster({});
            const ws = { readyState: 1, _syncMode: mode, sent: [], send(m) { this.sent.push(JSON.parse(m)); } };
            caster.subscribers.set(caster.key('bitcoin', 'regtest', 'indexer'), new Set([ws]));
            caster.broadcast('bitcoin', 'regtest', { type: 'block', dbType: 'indexer', block_index: 5,
                data: { blocks: [{ block_index: 5 }] }, linked_files: { mappings_files: OLDER } }, new Set(['blocks']));
            return ws.sent;
        };

        it('sends the field to a full subscriber', function () {
            assert.deepStrictEqual(messages('full')[0].linked_files, { mappings_files: OLDER });
        });

        it('leaves the field out for an infra-only subscriber', function () {
            assert.strictEqual('linked_files' in messages('infra-only')[0], false);
        });
    });

    describe('the catch-up snapshot', function () {
        const write = async (db, first, dbType = 'indexer', coin = 'bitcoin') => {
            const out = [];
            await new SnapshotBuilder(new Utility()).writeLinkedFileRows({ write: async (s) => { out.push(s); } }, db, dbType, first, coin, null);
            return out.join('');
        };

        it('writes the rows below the window in the same field', async function () {
            const db = { findLinkedFileMappingsBelow: sinon.stub().resolves(OLDER) };
            assert.deepStrictEqual(JSON.parse('{"tables":{}' + await write(db, 40) + '}').linked_files, { mappings_files: OLDER });
            assert.deepStrictEqual(db.findLinkedFileMappingsBelow.firstCall.args, [40, null, 40, 'BTC', null]);
        });

        it('leaves the document as it was when no link names an older file', async function () {
            assert.strictEqual(await write({ findLinkedFileMappingsBelow: sinon.stub().resolves([]) }, 40), '');
        });

        it('reads nothing without an action in the window or for a decoder', async function () {
            const db = { findLinkedFileMappingsBelow: sinon.stub().resolves(OLDER) };
            assert.strictEqual(await write(db, null), '');
            assert.strictEqual(await write(db, 40, 'decoder'), '');
            assert.strictEqual(db.findLinkedFileMappingsBelow.called, false);
        });

        it('skips a missing table and rethrows any other fault', async function () {
            assert.strictEqual(await write({ findLinkedFileMappingsBelow: sinon.stub().rejects(fault(1146)) }, 40), '');
            await assert.rejects(write({ findLinkedFileMappingsBelow: sinon.stub().rejects(fault(1205)) }, 40), /e1205/);
        });
    });

    describe('the replica write', function () {
        let applier, db;

        beforeEach(function () {
            db = { dbType: 'indexer', deleteRowsByKeyValues: sinon.stub().resolves(), insertRowValues: sinon.stub().resolves() };
            applier = new ClientApplier(db, new Utility(), 'bitcoin', 'regtest');
        });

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
    });

    it('allows one table in the field, and none for a decoder', function () {
        assert.deepStrictEqual([...allowedTables('linked_files', 'indexer')], ['mappings_files']);
        assert.deepStrictEqual([...allowedTables('linked_files', 'decoder')], []);
    });
});
