// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

'use strict';

const assert = require('assert');
const sinon = require('sinon');
const ClientSync = require('../../../../src/client/sync');
const Utility = require('../../../../src/util');
const HashVerifier = require('../../../../src/client/hash_verifier');

const REWIND_KEY = 'pending_rewind:indexer';

function makeSync(initialState){
    const durable = new Map(initialState || []);
    const replica = { tip: 13, halt: null };
    const db = {
        dbName: 'test_db', dbType: 'indexer',
        getLastBlock: sinon.stub().callsFake(async () => replica.tip),
        getBlockHashRow: sinon.stub().resolves(null),
        getActiveHalt: sinon.stub().callsFake(async () => replica.halt),
        recordHalt: sinon.stub().callsFake(async (dbType, blockIndex, reason) => {
            replica.halt = { block_index: blockIndex, reason };
            return replica.halt;
        }),
        clearHalt: sinon.stub().callsFake(async () => { replica.halt = null; return 1; }),
        getSyncState: sinon.stub().callsFake(async key => durable.has(key) ? durable.get(key) : null),
        setSyncState: sinon.stub().callsFake(async (key, value) => { durable.set(key, value); return true; }),
        deleteSyncState: sinon.stub().callsFake(async key => { durable.delete(key); return true; }),
        doQuery: sinon.stub().resolves([])
    };
    const rollback = {
        rollback: sinon.stub().callsFake(async blockIndex => { replica.tip = blockIndex - 1; })
    };
    const config = {
        SYNC_SOURCES: 'http://source:3006', MAX_ROLLBACK_DEPTH: 100,
        MAX_ROLLBACK_DEPTH_EXPLICIT: true, VERIFY_RECOMPUTE: false
    };
    const sync = new ClientSync('bitcoin', 'mainnet', db, {}, rollback,
        new HashVerifier(), config, new Utility());
    sync.running = true;
    sync.lastAppliedBlock = replica.tip;
    return { sync, db, rollback, durable, replica };
}

function installMaxDepthHalt(ctx){
    ctx.replica.halt = { block_index: 10, reason: 'max-rollback-depth-exceeded' };
    ctx.sync.installStartupHalt({
        block_index: 10, reason: 'max-rollback-depth-exceeded',
        mismatches: '[]', sources: '[]', detected_at: 'now'
    });
}

describe('ClientSync pending refused-reorg rewind recovery @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); });

    it('keeps the marker and installs a failure halt when the cleared rewind rejects', async function(){
        const ctx = makeSync();
        installMaxDepthHalt(ctx);
        sinon.stub(ctx.sync, 'handleReorg').rejects(new Error('rollback failed'));

        await ctx.sync.clearHalt();

        assert.strictEqual(ctx.durable.get(REWIND_KEY), '10');
        assert.strictEqual(ctx.db.setSyncState.calledBefore(ctx.db.clearHalt), true);
        assert.strictEqual(ctx.sync.getHaltInfo().reason, 'reorg-rollback-failed');
        assert.strictEqual(ctx.db.recordHalt.calledWith('indexer', 10, 'reorg-rollback-failed'), true);
    });

    it('recovers a crash marker before catch-up and removes it after the rewind', async function(){
        const ctx = makeSync([[REWIND_KEY, '10']]);
        sinon.stub(ctx.sync, 'restorePendingHalt').resolves(false);
        sinon.stub(ctx.sync, 'fetchAndApplySchema').resolves();
        sinon.stub(ctx.sync, 'healTailLookupsBeforeWalk').resolves('ok');
        sinon.stub(ctx.sync, 'resumeSnapshotCrossCheck').resolves('ok');
        sinon.stub(ctx.sync, 'verifyUnverifiedTail').resolves('ok');
        sinon.stub(ctx.sync, 'incrementalCatchUp').resolves();
        const reset = sinon.spy(ctx.sync, 'resetRollbackGuardState');

        await ctx.sync.synchronizeStoredReplica();

        assert.strictEqual(ctx.rollback.rollback.calledOnceWith(10), true);
        assert.strictEqual(reset.calledOnce, true);
        assert.strictEqual(ctx.durable.has(REWIND_KEY), false);
        assert.strictEqual(ctx.sync.lastAppliedBlock, 9);
        assert.strictEqual(ctx.sync.incrementalCatchUp.calledOnceWith(10), true);
        assert.strictEqual(ctx.rollback.rollback.calledBefore(ctx.sync.incrementalCatchUp), true);
    });
});

describe('ClientSync pending refused-reorg rewind clear boundaries @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); });

    it('keeps the max-depth halt when the pending marker write fails', async function(){
        const ctx = makeSync();
        installMaxDepthHalt(ctx);
        ctx.db.setSyncState.callsFake(async key => {
            if(key === REWIND_KEY) throw new Error('marker write failed');
            return true;
        });

        await assert.rejects(() => ctx.sync.clearHalt(), /halt clear was not persisted/);

        assert.strictEqual(ctx.sync.getHaltInfo().reason, 'max-rollback-depth-exceeded');
        assert.strictEqual(ctx.db.clearHalt.called, false);
        assert.strictEqual(ctx.durable.has(REWIND_KEY), false);
    });

    it('does not touch the marker when clearing a synthetic unread-state halt', async function(){
        const ctx = makeSync([[REWIND_KEY, '10']]);
        Reflect.set(ctx.sync, '_halted', {
            blockIndex: -1, reason: 'halt-state-check-failed', mismatches: [], sources: [], at: null
        });

        await ctx.sync.clearHalt();

        assert.strictEqual(ctx.db.setSyncState.called, false);
        assert.strictEqual(ctx.db.deleteSyncState.called, false);
        assert.strictEqual(ctx.durable.get(REWIND_KEY), '10');
        assert.strictEqual(ctx.db.clearHalt.called, false);
    });
});

describe('ClientSync pending refused-reorg rewind failure boundaries @regression', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); });

    it('keeps the marker and halts when the post-rewind tip read fails', async function(){
        const ctx = makeSync();
        installMaxDepthHalt(ctx);
        sinon.stub(ctx.sync, 'handleReorg').resolves();
        ctx.db.getLastBlock.rejects(new Error('tip read failed'));

        await ctx.sync.clearHalt();

        assert.strictEqual(ctx.durable.get(REWIND_KEY), '10');
        assert.strictEqual(ctx.sync.getHaltInfo().reason, 'reorg-rollback-failed');
    });

    it('does not replace a non-synthetic halt installed during the rewind', async function(){
        const ctx = makeSync();
        installMaxDepthHalt(ctx);
        sinon.stub(ctx.sync, 'handleReorg').callsFake(async () => {
            Reflect.set(ctx.sync, '_halted', {
                blockIndex: 10, reason: 'no-source-quorum', mismatches: [], sources: [], at: null
            });
            throw new Error('rewind stopped');
        });

        await ctx.sync.clearHalt();

        assert.strictEqual(ctx.durable.get(REWIND_KEY), '10');
        assert.strictEqual(ctx.sync.getHaltInfo().reason, 'no-source-quorum');
        assert.strictEqual(ctx.db.recordHalt.called, false);
    });

    it('deletes nothing when the startup marker read fails', async function(){
        const ctx = makeSync([[REWIND_KEY, '10']]);
        ctx.db.getSyncState.rejects(new Error('marker read failed'));

        await assert.rejects(() => ctx.sync.resumePendingRewind(), /marker read failed/);

        assert.strictEqual(ctx.db.deleteSyncState.called, false);
        assert.strictEqual(ctx.rollback.rollback.called, false);
        assert.strictEqual(ctx.durable.get(REWIND_KEY), '10');
    });
});
