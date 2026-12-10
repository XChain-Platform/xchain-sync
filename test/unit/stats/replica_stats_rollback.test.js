'use strict';

// Copyright © 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

const assert = require('assert');
const sinon = require('sinon');
const proxyquire = require('proxyquire').noPreserveCache();
const Utility = require('../../../src/util');
const realBalanceHelpers = require('../../../src/db/balance_helpers');
const realStats = require('../../../src/stats/engine');
const realTokenRefold = require('../../../src/db/token_refold');

function callIndex(events, name){
    const index = events.indexOf(name);
    assert.notStrictEqual(index, -1, name + ' was not recorded');
    return index;
}

function recording(events, name, result){
    return sinon.stub().callsFake(async () => {
        events.push(name);
        return result;
    });
}

function recordingQuery(events, prefix){
    return sinon.stub().callsFake(async query => {
        events.push(prefix + String(query));
        return [];
    });
}

function stubDb(events){
    return {
        dbType: 'indexer',
        doQuery: recordingQuery(events, 'query:'),
        doQueryStrict: recordingQuery(events, 'strict-query:'),
        getFirstActionIndex: recording(events, 'first-action', null),
        getLastBlock: recording(events, 'stored-tip', 120),
        getStatusId: sinon.stub().resolves(null),
        beginTransaction: recording(events, 'begin'),
        commitTransaction: recording(events, 'commit'),
        rollbackTransaction: recording(events, 'rollback')
    };
}

function stubStats(events){
    return {
        collectRange: sinon.stub().callsFake(async () => {
            events.push('stats-collect');
            return { token: ['TKN'] };
        }),
        applyRollback: recording(events, 'stats-apply')
    };
}

function loadClientRollback(events, stats, extraStubs){
    const balanceHelpers = Object.assign({}, realBalanceHelpers, {
        rebuildBalances: recording(events, 'balances-rebuild'),
        recomputeTokenSupplies: recording(events, 'supply-recompute')
    });
    const tokenRefold = Object.assign({}, realTokenRefold, {
        refoldTokenRows: sinon.stub().resolves({ skipped: [] })
    });
    return proxyquire('../../../src/client/rollback', Object.assign({
        '../stats/engine.js': stats,
        '../db/balance_helpers': balanceHelpers,
        '../db/token_refold': tokenRefold
    }, extraStubs));
}

function useRollbackHarness(){
    const harness = {};
    let previousStatsMode;

    beforeEach(function(){
        previousStatsMode = process.env.SYNC_STATS_READ_MODEL;
        delete process.env.SYNC_STATS_READ_MODEL;
        harness.events = [];
        harness.db = stubDb(harness.events);
        harness.stats = stubStats(harness.events);
        harness.ClientRollback = loadClientRollback(harness.events, harness.stats);
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });

    afterEach(function(){
        if(previousStatsMode === undefined) delete process.env.SYNC_STATS_READ_MODEL;
        else process.env.SYNC_STATS_READ_MODEL = previousStatsMode;
        sinon.restore();
    });

    harness.rollback = (ClientRollback = harness.ClientRollback) =>
        new ClientRollback(harness.db, new Utility(), 'bitcoin', 'regtest').rollback(100);
    return harness;
}

describe('replica stats rollback', function(){
    const harness = useRollbackHarness();

    it('collects before the transaction and applies after supply recompute before commit', async function(){
        const { events, db, stats } = harness;
        await harness.rollback();

        assert.ok(callIndex(events, 'stored-tip') < callIndex(events, 'stats-collect'));
        assert.ok(callIndex(events, 'stats-collect') < callIndex(events, 'begin'));
        assert.ok(callIndex(events, 'supply-recompute') < callIndex(events, 'stats-apply'));
        assert.ok(callIndex(events, 'stats-apply') < callIndex(events, 'commit'));
        assert.deepStrictEqual(db.getLastBlock.firstCall.args, [null, { rethrow: true }]);
        assert.deepStrictEqual(stats.collectRange.firstCall.args,
            [db, 100, 120, { coin: 'BTC', network: 'regtest' }]);
        assert.deepStrictEqual(stats.applyRollback.firstCall.args,
            [db, { token: ['TKN'] }, 99, { coin: 'BTC', network: 'regtest' }]);
    });
});

describe('replica stats rollback errors', function(){
    const harness = useRollbackHarness();

    it('commits when a stats family error is contained by the stats engine', async function(){
        const { events, db, stats } = harness;
        const family = {
            name: 'token',
            scopes: ['token'],
            statsTables: ['stats_token'],
            apply: sinon.stub().callsFake(async () => {
                events.push('stats-family-error');
                throw new Error('family apply failed');
            })
        };
        stats.applyRollback.callsFake((database, collected, toBlock, ctx) =>
            realStats.applyRollback(database, collected, toBlock,
                Object.assign({}, ctx, { families: [family] })));

        await harness.rollback();

        const countsReset = 'strict-query:DELETE FROM stats_counts WHERE scope IN (?)';
        const membersReset = 'strict-query:DELETE FROM stats_members WHERE scope IN (?)';
        const tableReset = 'strict-query:DELETE FROM stats_token';
        assert.strictEqual(family.apply.calledOnce, true);
        assert.ok(callIndex(events, 'stats-family-error') < callIndex(events, countsReset));
        assert.ok(callIndex(events, countsReset) < callIndex(events, membersReset));
        assert.ok(callIndex(events, membersReset) < callIndex(events, tableReset));
        assert.ok(callIndex(events, tableReset) < callIndex(events, 'commit'));
        assert.strictEqual(db.doQueryStrict.withArgs(
            'DELETE FROM stats_counts WHERE scope IN (?)', ['token']).callCount, 1);
        assert.strictEqual(db.doQueryStrict.withArgs(
            'DELETE FROM stats_members WHERE scope IN (?)', ['token']).callCount, 1);
        assert.strictEqual(db.doQueryStrict.withArgs('DELETE FROM stats_token').callCount, 1);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
        assert.strictEqual(db.rollbackTransaction.called, false);
    });

    it('rolls back when the stats engine rethrows a deadlock', async function(){
        const { events, db, stats } = harness;
        const error = Object.assign(new Error('deadlock found'), { errno: 1213 });
        stats.applyRollback.callsFake(async () => {
            events.push('stats-deadlock');
            throw error;
        });

        await assert.rejects(() => harness.rollback(), err => err === error);

        assert.ok(callIndex(events, 'stats-deadlock') < callIndex(events, 'rollback'));
        assert.strictEqual(db.commitTransaction.called, false);
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
    });
});

describe('replica stats rollback switch', function(){
    const harness = useRollbackHarness();

    it('does not read or write stats when the read model is off', async function(){
        const { events, db, stats } = harness;
        process.env.SYNC_STATS_READ_MODEL = 'off';

        await harness.rollback();

        assert.strictEqual(db.getLastBlock.called, false);
        assert.strictEqual(stats.collectRange.called, false);
        assert.strictEqual(stats.applyRollback.called, false);
        assert.deepStrictEqual(events.filter(event => /stats_/i.test(event)), []);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });

    for(const method of ['getLastBlock', 'doQueryStrict']){
        it('preserves rollback behavior for legacy db stubs without ' + method, async function(){
            const { events, db, stats } = harness;
            delete db[method];

            await harness.rollback();

            assert.strictEqual(stats.collectRange.called, false);
            assert.strictEqual(stats.applyRollback.called, false);
            assert.deepStrictEqual(events.filter(event => /stats_/i.test(event)), []);
            assert.strictEqual(db.commitTransaction.calledOnce, true);
        });
    }

    it('takes the switch from the config reader, where only off disables it', async function(){
        const { events, db, stats } = harness;
        const realConfig = require('../../../src/config');
        for(const [value, enabled] of [[undefined, true], ['', true], ['on', true], ['off', false]]){
            if(value === undefined) delete process.env.SYNC_STATS_READ_MODEL;
            else process.env.SYNC_STATS_READ_MODEL = value;
            const statsReadModelEnabledFromEnv = sinon.spy(realConfig.statsReadModelEnabledFromEnv);
            stats.collectRange.resetHistory();
            stats.applyRollback.resetHistory();

            await harness.rollback(loadClientRollback(events, stats, { '../config': { statsReadModelEnabledFromEnv } }));

            assert.strictEqual(statsReadModelEnabledFromEnv.calledOnce, true);
            assert.strictEqual(statsReadModelEnabledFromEnv.firstCall.returnValue, enabled);
            assert.strictEqual(stats.collectRange.called, enabled);
            assert.strictEqual(stats.applyRollback.called, enabled);
        }
        assert.strictEqual(db.commitTransaction.callCount, 4);
    });
});
