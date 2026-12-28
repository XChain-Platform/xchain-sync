/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 **********************************************************************
 * Tier 1 Fuzz: ClientApplier source tables
 *
 * Tests that a payload naming a table no source may ship is refused by name
 * before any row or clear reaches the database.
 */

const assert = require('assert');
const fc = require('fast-check');
const sinon = require('sinon');
const { NUM_RUNS, createMockDb, createMockUtil } = require('../setup/harness');
const { blockPayload, fullSnapshotPayload } = require('../helpers/generators/payloads');
const { withBlockNaturalKeys } = require('../helpers/block_natural_keys');

let ClientApplier, applier, db, util;

function useClientApplierHooks() {
    before(function () {
        ClientApplier = require('../../../src/client/applier');
    });

    beforeEach(function () {
        db = createMockDb();
        util = createMockUtil();
        applier = new ClientApplier(db, util);
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
    });

    afterEach(function () {
        sinon.restore();
    });
}

// Names no source may ship. balances is derived on the replica; only a full snapshot carries it.
const UNKNOWN_TABLES = ['fuzz_alpha', 'fuzz_omega'];
const DERIVED_OR_UNKNOWN = ['balances', ...UNKNOWN_TABLES];

// Property body: the payload is refused by table name and no row or clear reaches the database.
async function assertRefusedUnwritten(apply, table) {
    db.doQuery.resetHistory();
    db.commitTransaction.resetHistory();
    await assert.rejects(apply, { message: new RegExp('^Rejected unregistered source table ' + table + ' on ') });
    let writes = db.doQuery.getCalls().map(call => String(call.args[0]))
        .filter(sql => /^\s*(INSERT|DELETE|UPDATE|REPLACE|TRUNCATE)\b/i.test(sql));
    assert.deepStrictEqual(writes, []);
    assert.strictEqual(db.commitTransaction.callCount, 0);
}

describe('Tier 1 - ClientApplier @tier1', function () {
    this.timeout(0);
    useClientApplierHooks();

    describe('unregistered source tables', function () {

        it('refuses a block that names one before any write', function () {
            return fc.assert(fc.asyncProperty(blockPayload(), fc.constantFrom(...DERIVED_OR_UNKNOWN),
                async (payload, table) => {
                    db.getBlockHashRow.resolves(null);
                    payload.data[table] = [{ id: 1 }];
                    await assertRefusedUnwritten(() => applier.applyBlock(payload), table);
                }
            ), { numRuns: NUM_RUNS });
        });

        for (let [method, names] of [['applyFullSnapshot', UNKNOWN_TABLES], ['applyIncrementalSnapshot', DERIVED_OR_UNKNOWN]]) {
            it('refuses one in ' + method + ' before any write', function () {
                return fc.assert(fc.asyncProperty(fullSnapshotPayload(), fc.constantFrom(...names),
                    async (snapshot, table) => {
                        snapshot.tables[table] = [{ id: 1 }];
                        await assertRefusedUnwritten(() => applier[method](withBlockNaturalKeys(snapshot)), table);
                    }
                ), { numRuns: NUM_RUNS });
            });
        }
    });
});
