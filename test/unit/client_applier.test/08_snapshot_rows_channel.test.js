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
const ClientApplier = require('../../../src/client/applier');
const Utility = require('../../../src/util');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const { allowedTables, FORBIDDEN } = require('../../../src/client/apply_table_policy');
const { withDbMixins } = require('../../helpers/db_mixins.js');

const REVEALED = { address_id: 26963, pubkey: '0371ac8b18ae676b93208bf1c78be2492570db83fa2cdb6618ff2d3115005139a1' };

function createMockDb(dbType){
    const db = withDbMixins({
        doQuery: sinon.stub().resolves([]),
        getBlockHashRow: sinon.stub().resolves(null),
        beginTransaction: sinon.stub().resolves(),
        commitTransaction: sinon.stub().resolves(),
        rollbackTransaction: sinon.stub().resolves()
    });
    if(dbType) db.dbType = dbType;
    return db;
}

function blockPayload(extra){
    return Object.assign({
        type: 'block', block_index: 167086, schema_version: SCHEMA_VERSION.indexer,
        data: { blocks: [{ block_index: 167086 }] }
    }, extra);
}

function registerSnapshotRowPolicyTests(){
    it('allows only indexer pubkeys on the channel and nothing replica-local', function(){
        assert.deepStrictEqual([...allowedTables('snapshot_rows', 'indexer')], ['pubkeys']);
        assert.deepStrictEqual([...allowedTables('snapshot_rows', 'decoder')], []);
        for(const table of allowedTables('snapshot_rows', 'indexer'))
            assert.strictEqual(FORBIDDEN.has(table), false, table);
    });

    it('writes a revealed key with INSERT IGNORE so a known key is never replaced', async function(){
        const db = createMockDb();
        const applier = new ClientApplier(db, new Utility());

        await applier.applySnapshotRows({ pubkeys: [REVEALED] });

        const inserts = db.doQuery.getCalls().map(c => c.args[0]).filter(sql => /INTO `?pubkeys`?/.test(sql));
        assert.strictEqual(inserts.length, 1);
        assert.ok(inserts[0].startsWith('INSERT IGNORE'), inserts[0]);
    });

    it('rejects any other table before the first write', async function(){
        for(const table of ['actions', 'sync_state', 'index_addresses']){
            const applier = new ClientApplier(createMockDb(), new Utility());
            const insert = sinon.stub(applier, 'insertRows').resolves();
            await assert.rejects(() => applier.applySnapshotRows({ pubkeys: [REVEALED], [table]: [{ id: 1 }] }),
                /Rejected/);
            assert.strictEqual(insert.called, false, table);
        }
    });
}

function registerSnapshotRowApplyTests(){
    it('ignores a payload with no channel', async function(){
        const applier = new ClientApplier(createMockDb(), new Utility());
        const insert = sinon.stub(applier, 'insertRows').resolves();
        await applier.applySnapshotRows(undefined);
        assert.strictEqual(insert.called, false);
    });

    it('skips the write when the replica has no pubkeys table', async function(){
        const applier = new ClientApplier(createMockDb(), new Utility());
        sinon.stub(applier, 'insertRows').rejects(Object.assign(new Error('no table'), { errno: 1146 }));
        await applier.applySnapshotRows({ pubkeys: [REVEALED] });
    });

    it('fails the block on any other write error so it is retried', async function(){
        const applier = new ClientApplier(createMockDb(), new Utility());
        sinon.stub(applier, 'insertRows').rejects(Object.assign(new Error('deadlock'), { errno: 1213 }));
        await assert.rejects(() => applier.applySnapshotRows({ pubkeys: [REVEALED] }), /deadlock/);
    });

    it('applies the channel inside the live block transaction', async function(){
        const db = createMockDb();
        const applier = new ClientApplier(db, new Utility());
        sinon.stub(applier, 'insertBlockRows').resolves();
        sinon.stub(applier, 'applyIndexerBlockState').resolves();
        const apply = sinon.spy(applier, 'applySnapshotRows');
        sinon.stub(applier, 'insertRows').resolves();

        assert.strictEqual(await applier.applyBlock(blockPayload({ snapshot_rows: { pubkeys: [REVEALED] } })), true);

        assert.strictEqual(apply.calledOnce, true);
        assert.ok(apply.calledAfter(db.beginTransaction) && apply.calledBefore(db.commitTransaction));
        assert.deepStrictEqual(applier.insertRows.firstCall.args.slice(0, 2), ['pubkeys', [REVEALED]]);
    });
}

describe('ClientApplier snapshot_rows channel @regression', function(){
    beforeEach(function(){ sinon.stub(console, 'log'); sinon.stub(console, 'error'); });
    afterEach(function(){ sinon.restore(); });
    registerSnapshotRowPolicyTests();
    registerSnapshotRowApplyTests();
});
