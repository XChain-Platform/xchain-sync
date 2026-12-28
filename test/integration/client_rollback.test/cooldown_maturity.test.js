// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('assert');
const sinon  = require('sinon');
const testDb = require('../helpers/testDb');
const ClientRollback = require('../../../src/client/rollback');

const DB_NAME = 'xchain_sync_test_maturity';
const VALID = 3;
const COMPLETED = 8;
const CAPABILITY = 40;
const CONTRACT = 41;

// One capability unstake and one contract unstake, both begun at block 50 and matured at block
// 100: the refund credit and negative release are written and the status is 'completed'.
async function seedMaturedUnstakes(db) {
    await db.doQuery("INSERT INTO index_statuses (id, status) VALUES (?, 'valid'), (?, 'completed')", [VALID, COMPLETED]);
    await db.doQuery("INSERT INTO index_tickers (id, tick) VALUES (9, 'XCHAIN'), (4, 'BONDED')");
    await db.doQuery('INSERT INTO unstakes (action_index, source_id, signing_pubkey_id, cooldown_end_block, ' +
        'amount, status_id, block_index) VALUES (?, 7, 1, 100, 5, ?, 50)', [CAPABILITY, COMPLETED]);
    await db.doQuery('INSERT INTO contract_unstakes (action_index, source_id, signing_pubkey_id, ' +
        'target_contract_index, tick_id, cooldown_end_block, amount, status_id, block_index) ' +
        'VALUES (?, 7, 1, 2, 4, 100, 6, ?, 50)', [CONTRACT, COMPLETED]);
    await db.doQuery('INSERT INTO credits (action_index, address_id, tick_id, amount) VALUES (?, 7, 9, 5), (?, 7, 4, 6)',
        [CAPABILITY, CONTRACT]);
    await db.doQuery('INSERT INTO escrows (action_index, address_id, tick_id, amount) VALUES (?, 7, 9, -5), (?, 7, 4, -6)',
        [CAPABILITY, CONTRACT]);
}

async function heldActions(db, table) {
    const rows = await db.doQuery('SELECT action_index FROM ' + table + ' ORDER BY action_index');
    return rows.map(row => Number(row.action_index));
}

async function statusOf(db, table) {
    return Number((await db.doQuery('SELECT status_id FROM ' + table))[0].status_id);
}

let db, rollback, restore;

function useMaturedReplica() {
    before(async function() {
        db = await testDb.createDatabase(DB_NAME);
        await testDb.seedSchema(db);
        rollback = new ClientRollback(db, testDb.util, undefined, 'regtest');
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
    });

    beforeEach(async function() {
        restore = null;
        await testDb.truncateAll(db);
        await seedMaturedUnstakes(db);
    });

    afterEach(async function() {
        if (restore) await db.doQuery(restore);
    });

    after(async function() {
        sinon.restore();
        await db.close();
        await testDb.dropDatabase(DB_NAME);
    });
}

describe('Integration: ClientRollback cooldown maturity schema gaps', function() {
    useMaturedReplica();

    it('reverses both maturities on a full schema', async function() {
        await rollback.rollback(100);

        assert.deepStrictEqual(await heldActions(db, 'credits'), []);
        assert.deepStrictEqual(await heldActions(db, 'escrows'), []);
        assert.strictEqual(await statusOf(db, 'unstakes'), VALID);
        assert.strictEqual(await statusOf(db, 'contract_unstakes'), VALID);
    });

    it('reverses the capability maturity when the contract table is missing', async function() {
        await db.doQuery('RENAME TABLE contract_unstakes TO contract_unstakes_absent');
        restore = 'RENAME TABLE contract_unstakes_absent TO contract_unstakes';

        await rollback.rollback(100);

        assert.deepStrictEqual(await heldActions(db, 'credits'), [CONTRACT]);
        assert.deepStrictEqual(await heldActions(db, 'escrows'), [CONTRACT]);
        assert.strictEqual(await statusOf(db, 'unstakes'), VALID);
        assert.strictEqual(await statusOf(db, 'contract_unstakes_absent'), COMPLETED);
    });

    it('restores a deleted refund when a later statement of its path hits a missing column', async function() {
        await db.doQuery('ALTER TABLE escrows RENAME COLUMN amount TO amount_absent');
        restore = 'ALTER TABLE escrows RENAME COLUMN amount_absent TO amount';

        await rollback.rollback(100);

        assert.deepStrictEqual(await heldActions(db, 'credits'), [CAPABILITY, CONTRACT]);
        assert.deepStrictEqual(await heldActions(db, 'escrows'), [CAPABILITY, CONTRACT]);
        assert.strictEqual(await statusOf(db, 'unstakes'), COMPLETED);
        assert.strictEqual(await statusOf(db, 'contract_unstakes'), COMPLETED);
    });

    it('reverses both refunds when the replica has no escrows table', async function() {
        await db.doQuery('RENAME TABLE escrows TO escrows_absent');
        restore = 'RENAME TABLE escrows_absent TO escrows';

        await rollback.rollback(100);

        assert.deepStrictEqual(await heldActions(db, 'credits'), []);
        assert.strictEqual(await statusOf(db, 'unstakes'), VALID);
        assert.strictEqual(await statusOf(db, 'contract_unstakes'), VALID);
    });
});
