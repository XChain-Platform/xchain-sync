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
const zlib = require('zlib');
const { PassThrough } = require('stream');
const ClientApplier = require('../../../src/client/applier');
const ClientSync = require('../../../src/client/sync');
const SnapshotBuilder = require('../../../src/server/snapshot_builder');
const Utility = require('../../../src/util');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const balanceHelpers = require('../../../src/db/balance_helpers');
const { withDbMixins } = require('../../helpers/db_mixins.js');

function createMockDb(){
    return withDbMixins({
        doQuery: sinon.stub().resolves([]),
        getBlockHashRow: sinon.stub().resolves(null),
        beginTransaction: sinon.stub().resolves(),
        commitTransaction: sinon.stub().resolves(),
        rollbackTransaction: sinon.stub().resolves(),
        truncateTable: sinon.stub().resolves()
    });
}

let applier, db, util;

function prepareClientApplier(){
    db = createMockDb();
    util = new Utility();
    applier = new ClientApplier(db, util);
    sinon.stub(console, 'log');
    sinon.stub(console, 'error');
}

function restoreClientApplier(){
    sinon.restore();
}

function applyDispensersReplaceTests(){
    it('is a no-op on a non-decoder DB', async function(){
        // createMockDb has no dbType (indexer-shaped); the guard short-circuits.
        await applier.applyDispensersReplace([{ tx_index: 1, address_id: 2 }]);
        assert.strictEqual(db.beginTransaction.called, false);
        assert.strictEqual(db.doQuery.called, false);
    });

    it('replaces atomically: DELETE then INSERT inside one transaction (decoder)', async function(){
        db.dbType = 'decoder';
        await applier.applyDispensersReplace([
            { tx_index: 5, address_id: 9, expiration: 1700000000, expired_block_index: null },
            { tx_index: 7, address_id: 2, expiration: 1700000001, expired_block_index: 42 }
        ]);
        assert.ok(db.beginTransaction.calledOnce, 'opened a transaction');
        assert.ok(db.commitTransaction.calledOnce, 'committed');
        assert.strictEqual(db.rollbackTransaction.called, false);
        let calls = db.doQuery.getCalls().map(c => c.args[0]);
        assert.ok(/^DELETE FROM `dispensers`/.test(calls[0]), 'DELETE runs first');
        assert.ok(calls.some(q => /^INSERT INTO `dispensers`/.test(q)), 'rows re-inserted with plain INSERT (not IGNORE)');
    });

    it('clears the table even when the new set is empty (decoder)', async function(){
        db.dbType = 'decoder';
        await applier.applyDispensersReplace([]);
        assert.ok(db.beginTransaction.calledOnce);
        assert.ok(db.commitTransaction.calledOnce);
        let calls = db.doQuery.getCalls().map(c => c.args[0]);
        assert.ok(/^DELETE FROM `dispensers`/.test(calls[0]));
        assert.ok(!calls.some(q => /^INSERT/.test(q)), 'no INSERT for an empty set');
    });

    it('rolls back and rethrows if a write fails (decoder, table left intact)', async function(){
        db.dbType = 'decoder';
        db.doQuery.rejects(new Error('boom'));
        let threw = false;
        try { await applier.applyDispensersReplace([{ tx_index: 1, address_id: 2 }]); }
        catch(e){ threw = true; }
        assert.ok(threw, 'error propagates so the caller can leave the table intact');
        assert.ok(db.rollbackTransaction.calledOnce, 'transaction rolled back');
        assert.strictEqual(db.commitTransaction.called, false);
    });
}

function pinnedDispensersReplaceTests(){
    it('takes the pinned client path before replacing the decoder table', async function(){
        db.dbType = 'decoder';
        db.getBlockHashRow.resolves({ block_hash: 'hash100' });
        let context = {
            lastAppliedBlock: 100,
            lastHashes: { block_hash: 'hash100' },
            db,
            applier,
            withApplyLock: async fn => fn()
        };
        let dump = {
            all: [{ tx_index: 5, address_id: 9, expiration: 1700000000, expired_block_index: null }],
            anchor: { mode: 'pinned', height: 100, hash: 'hash100' }
        };

        assert.strictEqual(await ClientSync.prototype.applyDispensersDump.call(context, dump, 100), true);
        assert.strictEqual(db.getBlockHashRow.calledWith(100, null, { rethrow: true }), true);
        assert.ok(db.doQuery.calledWithMatch(/^DELETE FROM `dispensers`/));
        assert.ok(db.commitTransaction.calledOnce);
    });
}

function streamDispensersIdentityTests(){
    it('publishes the tip and rows read from one repeatable-read snapshot', async function(){
        let conn = { snapshot: true };
        let producerDb = withDbMixins({
            dbType: 'decoder',
            beginReadSnapshot: sinon.stub().resolves(conn),
            commitReadSnapshot: sinon.stub().resolves(),
            rollbackReadSnapshot: sinon.stub().resolves(),
            getLastBlock: sinon.stub().resolves(100),
            getBlockHashRow: sinon.stub().resolves({ block_index: 100, block_hash: 'hash100' }),
            doQueryStrict: sinon.stub().resolves([{ tx_index: 5, address_id: 9 }])
        });
        let response = new PassThrough();
        let chunks = [];
        response.on('data', chunk => chunks.push(chunk));
        response.setHeader = sinon.stub();
        let builder = new SnapshotBuilder(util);

        await new Promise((resolve, reject) => {
            response.on('finish', resolve);
            builder.streamDispensers(producerDb, NaN, NaN, response).catch(reject);
        });

        let body = JSON.parse(zlib.gunzipSync(Buffer.concat(chunks)).toString());
        assert.strictEqual(body.block_height, 100);
        assert.strictEqual(body.block_hash, 'hash100');
        assert.deepStrictEqual(body.rows, [{ tx_index: 5, address_id: 9 }]);
        assert.strictEqual(producerDb.getLastBlock.calledWith(conn, { rethrow: true }), true);
        assert.strictEqual(producerDb.getBlockHashRow.calledWith(100, conn, { rethrow: true }), true);
        assert.strictEqual(producerDb.doQueryStrict.firstCall.args[2], conn);
        assert.strictEqual(producerDb.commitReadSnapshot.calledWith(conn), true);
        assert.strictEqual(producerDb.rollbackReadSnapshot.called, false);
    });
}

function clientApplierTests(){
    beforeEach(prepareClientApplier);
    afterEach(restoreClientApplier);
    describe('applyDispensersReplace', applyDispensersReplaceTests);
    describe('applyDispensersReplace pinned source', pinnedDispensersReplaceTests);
    describe('streamDispensers identity', streamDispensersIdentityTests);
}

describe('ClientApplier', clientApplierTests);
