// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md.

// fetchAndApplySchema needs a multi-pass, fail-closed halt: the old single-pass catch swallowed every DDL
// error, so an FK-ordering miss self-healed across bootstrap re-routes but a genuine fault (permissions, disk,
// lock, malformed DDL) left the table uncreated and the next snapshot apply looped forever on errno 1146/1054
// with halted:false (no signal). The fix runs an ordering fixpoint so ordering misses resolve in one
// bootstrap, then records a durable halt for any table still failing.

const assert = require('assert');
const sinon  = require('sinon');
const axios  = require('axios');
const ClientSync = require('../../src/client/sync');
const Utility = require('../../src/util');
const HashVerifier = require('../../src/client/hash_verifier');
// A fake database gains the real query methods it lacks, so a query that moved
// into a named db method still reaches the fake's doQuery exactly as before.
const { withDbMixins } = require('../helpers/db_mixins.js');

function createMockDb(){
    return {
        dbName: 'test_db',
        dbType: 'indexer',
        getLastBlock: sinon.stub().resolves(null),
        doQuery: sinon.stub().resolves([]),
        addMissingColumns: sinon.stub().resolves(),
        recordHalt: sinon.stub().resolves({ block_index: 0 }),
        getActiveHalt: sinon.stub().resolves(null),
        clearHalt: sinon.stub().resolves(1)
    };
}

function makeSync(db){
    const config = { SYNC_SOURCES: 'http://a:3006', VERIFY_HASHES: true };
    const applier = { applyBlock: sinon.stub().resolves() };
    return new ClientSync('bitcoin', 'mainnet', withDbMixins(db), applier,
        { rollback: sinon.stub().resolves() }, new HashVerifier(), config, new Utility());
}

// A doQuery fake that models real table creation: information_schema lookups
// report whether a table has been created yet; CREATE statements succeed or
// throw per the supplied policy and, on success, mark the table created.
function installDoQuery(db, policy){
    const created = new Set();
    db.doQuery = sinon.stub().callsFake(async (sql, params) => {
        if(/information_schema\.tables/.test(sql)){
            return created.has(params[1]) ? [{ ok: 1 }] : [];
        }
        const m = sql.match(/CREATE TABLE `([A-Za-z0-9_]+)`/);
        if(m){
            const table = m[1];
            const verdict = policy(table, created); // 'ok' | Error
            if(verdict === 'ok'){ created.add(table); return []; }
            throw verdict;
        }
        return [];
    });
    return created;
}

// The CREATE TABLE fixpoint cases: an ordering miss resolves, a genuine fault halts.
// state.db and state.sync are rebuilt by the describe's beforeEach.
function registerFixpointCases(state){
    it('resolves FK ordering across passes without halting', async function(){
        // B is listed before A but depends on A, so B fails until A exists.
        sinon.stub(axios, 'get').resolves({ data: { tables: {
            B: 'CREATE TABLE `B` (id INT)',
            A: 'CREATE TABLE `A` (id INT)'
        }}});
        const created = installDoQuery(state.db, (table, have) => {
            if(table === 'B' && !have.has('A')){ const e = new Error('FK'); e.errno = 1215; return e; }
            return 'ok';
        });

        await state.sync.fetchAndApplySchema('http://a:3006');

        assert.ok(created.has('A') && created.has('B'), 'both tables created');
        assert.strictEqual(state.sync.isHalted(), false, 'ordering miss must not halt');
        assert.ok(state.db.recordHalt.notCalled, 'no durable halt for an ordering miss');
    });

    it('records a durable halt when a genuine DDL fault survives the fixpoint', async function(){
        sinon.stub(axios, 'get').resolves({ data: { tables: {
            C: 'CREATE TABLE `C` (id INT)'
        }}});
        installDoQuery(state.db, () => { const e = new Error('access denied'); e.errno = 1142; return e; });

        await state.sync.fetchAndApplySchema('http://a:3006');

        assert.strictEqual(state.sync.isHalted(), true, 'genuine fault must halt');
        const info = state.sync.getHaltInfo();
        assert.strictEqual(info.reason, 'schema-apply-failed');
        assert.deepStrictEqual(info.mismatches, [{ table: 'C', errno: 1142, message: 'access denied' }]);
        assert.ok(state.db.recordHalt.calledOnce, 'halt persisted via recordHalt');
        assert.strictEqual(state.db.recordHalt.firstCall.args[2], 'schema-apply-failed');
    });
}

// The column self-heal, fetch-failure and bootstrap-abort cases.
function registerHaltPathCases(state){
    it('rejects CREATE text whose table name differs from its schema key', async function(){
        sinon.stub(axios, 'get').resolves({ data: { tables: {
            blocks: 'CREATE TABLE `sync_state` (`state_key` varchar(64))'
        }}});
        await state.sync.fetchAndApplySchema('http://a:3006');
        assert.strictEqual(state.db.doQuery.called, false);
        assert.strictEqual(state.sync.isHalted(), false);
    });

    // The table already exists, so the apply never reaches CREATE TABLE and the fault is in the column
    // self-heal. That path used to swallow the server's refusal and report success, leaving the replica to
    // fail every later row on errno 1054 with halted:false. The refusal now reaches the fixpoint.
    it('records a durable halt when the column self-heal on an existing table is refused', async function(){
        sinon.stub(axios, 'get').resolves({ data: { tables: {
            pubkeys: 'CREATE TABLE `pubkeys` (id INT)'
        }}});
        state.db.doQuery = sinon.stub().callsFake(async (sql) => {
            if(/information_schema\.tables/.test(sql)) return [{ ok: 1 }];   // table already exists
            return [];
        });
        const refusal = new Error('there can be only one auto column and it must be defined as a key');
        refusal.errno = 1075;
        state.db.addMissingColumns = sinon.stub().rejects(refusal);

        await state.sync.fetchAndApplySchema('http://a:3006');

        assert.strictEqual(state.sync.isHalted(), true, 'a refused ALTER must halt, not pass silently');
        const info = state.sync.getHaltInfo();
        assert.strictEqual(info.reason, 'schema-apply-failed');
        assert.deepStrictEqual(info.mismatches.map(m => [m.table, m.errno]), [['pubkeys', 1075]]);
        assert.ok(state.db.recordHalt.calledOnce);
    });

    it('does NOT halt on a schema-fetch transport failure (not a DDL fault)', async function(){
        sinon.stub(axios, 'get').rejects(new Error('ECONNREFUSED'));
        await state.sync.fetchAndApplySchema('http://a:3006');
        assert.strictEqual(state.sync.isHalted(), false, 'a fetch failure is left to the retry loop');
        assert.ok(state.db.recordHalt.notCalled);
    });

    it('aborts the bootstrap round once a schema halt is recorded', async function(){
        sinon.stub(axios, 'get').resolves({ data: { tables: {
            C: 'CREATE TABLE `C` (id INT)'
        }}});
        installDoQuery(state.db, () => { const e = new Error('disk full'); e.errno = 1021; return e; });
        state.sync.sources = ['http://a:3006'];

        const ok = await state.sync.bootstrapRotateSources();
        assert.strictEqual(ok, false, 'round returns false (does not proceed to snapshot download)');
        assert.strictEqual(state.sync.isHalted(), true);
    });
}

describe('ClientSync.fetchAndApplySchema multi-pass + fail-closed halt', function(){
    const state = {};
    beforeEach(function(){
        state.db = createMockDb();
        state.sync = makeSync(state.db);
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); });

    registerFixpointCases(state);
    registerHaltPathCases(state);
});
