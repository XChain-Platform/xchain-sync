// Copyright © 2025-2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC - https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('assert');
const sinon  = require('sinon');
const setup  = require('../helpers/setup');
const testDb = require('../helpers/testDb');
const { findLedgerTouchedTokens } = require('../../../src/db/credits');

const TOKENS = 400;
const BLOCKS = 6;
const ACTIONS_PER_BLOCK = 40;
const LEDGERS = ['credits', 'debits', 'escrows'];

// The earlier wording, kept as the reference for which rows belong in the answer.
const REFERENCE_SQL = "SELECT t.* FROM `tokens` t WHERE t.tick_id IN (" +
    LEDGERS.map(table => "SELECT l.tick_id FROM " + table + " l JOIN actions a ON a.action_index = l.action_index " +
        "WHERE a.block_index BETWEEN ? AND ? AND l.tick_id IS NOT NULL").join(" UNION ") +
    ") ORDER BY t.id";

// Every token once, then second rows that share a tick or an action, and one token without a tick.
function tokenRows(){
    const rows = [];
    for(let i = 1; i <= TOKENS; i++) rows.push([i, 10000 + i, String(i), 8]);
    for(let i = 1; i <= TOKENS; i += 7) rows.push([i, 20000 + i, 'second row of a tick', 8]);
    for(let i = 1; i <= TOKENS; i += 11) rows.push([i, 10000 + i, 'second row of an action', 8]);
    rows.push([null, 30000, 'no tick', 8]);
    return rows;
}

// Each ledger touches its own ticks: some repeated, some null, some without a token.
function ledgerRows(salt){
    const rows = [];
    for(let action = 1; action <= BLOCKS * ACTIONS_PER_BLOCK; action++){
        if(action % 3 === salt) continue;
        const tick = (action * (salt + 5)) % (TOKENS + 20) + 1;
        rows.push([action, 1, action % 9 === 0 ? null : tick, '1']);
        if(action % 4 === 0) rows.push([action, 2, tick, '2']);
        if(action % 5 === 0) rows.push([action, 3, 1, '3']);
    }
    return rows;
}

async function insertAll(db, table, columns, rows){
    const marks = rows.map(() => '(' + columns.map(() => '?').join(',') + ')').join(',');
    await db.doQuery('INSERT INTO `' + table + '` (' + columns.join(',') + ') VALUES ' + marks, rows.flat());
}

async function seed(db){
    const actions = [];
    for(let action = 1; action <= BLOCKS * ACTIONS_PER_BLOCK; action++)
        actions.push([action, 1, Math.ceil(action / ACTIONS_PER_BLOCK)]);
    await insertAll(db, 'actions', ['action_index', 'action_id', 'block_index'], actions);
    await insertAll(db, 'tokens', ['tick_id', 'action_index', 'supply', 'decimals'], tokenRows());
    for(let i = 0; i < LEDGERS.length; i++)
        await insertAll(db, LEDGERS[i], ['action_index', 'address_id', 'tick_id', 'amount'], ledgerRows(i));
    await db.doQuery('ANALYZE TABLE actions, tokens, credits, debits, escrows');
}

describe('Integration: tokens touched by the ledgers of a block window', function() {

    let db;

    before(async function() {
        await setup.globalSetup();
        db = setup.getSourceDb();
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
        await testDb.truncateAll(db);
        await seed(db);
    });

    after(async function() {
        sinon.restore();
        await setup.globalTeardown();
    });

    it('reads the ledgers once, not once per token', async function() {
        // Send the query the method really builds to the database as an EXPLAIN.
        const explainer = { doQuery: (sql, args, conn) => db.doQuery('EXPLAIN ' + sql, args, conn) };
        const plan = await findLedgerTouchedTokens.call(explainer, 2, 2);
        assert.ok(plan.length >= LEDGERS.length, 'the database returned no plan');
        const repeated = plan.filter(step => /DEPENDENT/.test(step.select_type));
        assert.deepStrictEqual(repeated.map(step => step.select_type + ' ' + step.table), []);
    });

    it('returns the same rows in the same order as the reference wording', async function() {
        for(const [from, to] of [[1, 1], [3, 3], [2, 5], [1, BLOCKS], [BLOCKS + 1, BLOCKS + 9]]){
            const expected = await db.doQuery(REFERENCE_SQL, [from, to, from, to, from, to]);
            const actual = await findLedgerTouchedTokens.call(db, from, to);
            assert.deepStrictEqual([...actual], [...expected], 'window ' + from + ' to ' + to);
            assert.strictEqual(actual.length > 0, from <= BLOCKS);
        }
    });
});
