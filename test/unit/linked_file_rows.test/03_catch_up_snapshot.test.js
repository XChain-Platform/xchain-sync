// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Pins what the catch-up snapshot writes for links whose file is below the window.

const assert = require('assert');
const sinon = require('sinon');
const SnapshotBuilder = require('../../../src/server/snapshot_builder');
const Utility = require('../../../src/util');
const { OLDER, fault } = require('./helpers/linked_file_rows_suite');

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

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
});
