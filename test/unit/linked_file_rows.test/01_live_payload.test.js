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
// tests pin the field the rows travel in on the live stream and what it costs, without a
// database. test/integration/linked_file_mapping.test proves the same on a real one.

const assert = require('assert');
const sinon = require('sinon');
const ServerPoller = require('../../../src/server/poller');
const { withDbMixins } = require('../../helpers/db_mixins.js');
const Utility = require('../../../src/util');
const { LINK, OLDER, fault } = require('./helpers/linked_file_rows_suite');

let poller, reads;
const block = (data) => ({ data: { actions: [{ action_index: 40 }, { action_index: 41 }, { action_index: 42 }], ...data } });

// A poller over a database that answers every read with the older rows.
function registerPollerHook() {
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
}

function registerPayloadTests() {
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
}

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

    describe('the live payload', function () {
        registerPollerHook();
        registerPayloadTests();
    });
});
