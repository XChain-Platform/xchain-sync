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

describe('replica stats rollback', function(){
    let previousStatsMode;
    let events;
    let db;
    let stats;
    let ClientRollback;

    beforeEach(function(){
        previousStatsMode = process.env.SYNC_STATS_READ_MODEL;
        delete process.env.SYNC_STATS_READ_MODEL;
        events = [];

        db = {
            dbType: 'indexer',
            doQuery: sinon.stub().callsFake(async query => {
                events.push('query:' + String(query));
                return [];
            }),
            doQueryStrict: sinon.stub().callsFake(async query => {
                events.push('strict-query:' + String(query));
                return [];
            }),
            getFirstActionIndex: sinon.stub().callsFake(async () => {
                events.push('first-action');
                return null;
            }),
            getLastBlock: sinon.stub().callsFake(async () => {
                events.push('stored-tip');
                return 120;
            }),
            getStatusId: sinon.stub().resolves(null),
            beginTransaction: sinon.stub().callsFake(async () => events.push('begin')),
            commitTransaction: sinon.stub().callsFake(async () => events.push('commit')),
            rollbackTransaction: sinon.stub().callsFake(async () => events.push('rollback'))
        };

        stats = {
            collectRange: sinon.stub().callsFake(async () => {
                events.push('stats-collect');
                return { token: ['TKN'] };
            }),
            applyRollback: sinon.stub().callsFake(async () => events.push('stats-apply'))
        };
        const balanceHelpers = Object.assign({}, realBalanceHelpers, {
            rebuildBalances: sinon.stub().callsFake(async () => events.push('balances-rebuild')),
            recomputeTokenSupplies: sinon.stub().callsFake(async () => events.push('supply-recompute'))
        });
        const tokenRefold = Object.assign({}, realTokenRefold, {
            refoldTokenRows: sinon.stub().resolves({ skipped: [] })
        });
        ClientRollback = proxyquire('../../../src/client/rollback', {
            '../stats/engine.js': stats,
            '../db/balance_helpers': balanceHelpers,
            '../db/token_refold': tokenRefold
        });
        sinon.stub(console, 'log');
        sinon.stub(console, 'warn');
        sinon.stub(console, 'error');
    });

    afterEach(function(){
        if(previousStatsMode === undefined) delete process.env.SYNC_STATS_READ_MODEL;
        else process.env.SYNC_STATS_READ_MODEL = previousStatsMode;
        sinon.restore();
    });

    function rollback(){
        return new ClientRollback(db, new Utility(), 'bitcoin', 'regtest').rollback(100);
    }

    it('collects before the transaction and applies after supply recompute before commit', async function(){
        await rollback();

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

    it('commits when a stats family error is contained by the stats engine', async function(){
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

        await rollback();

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
        const error = Object.assign(new Error('deadlock found'), { errno: 1213 });
        stats.applyRollback.callsFake(async () => {
            events.push('stats-deadlock');
            throw error;
        });

        await assert.rejects(() => rollback(), err => err === error);

        assert.ok(callIndex(events, 'stats-deadlock') < callIndex(events, 'rollback'));
        assert.strictEqual(db.commitTransaction.called, false);
        assert.strictEqual(db.rollbackTransaction.calledOnce, true);
    });

    it('does not read or write stats when the read model is off', async function(){
        process.env.SYNC_STATS_READ_MODEL = 'off';

        await rollback();

        assert.strictEqual(db.getLastBlock.called, false);
        assert.strictEqual(stats.collectRange.called, false);
        assert.strictEqual(stats.applyRollback.called, false);
        assert.deepStrictEqual(events.filter(event => /stats_/i.test(event)), []);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });

    it('preserves rollback behavior for legacy db stubs without a tip reader', async function(){
        delete db.getLastBlock;

        await rollback();

        assert.strictEqual(stats.collectRange.called, false);
        assert.strictEqual(stats.applyRollback.called, false);
        assert.deepStrictEqual(events.filter(event => /stats_/i.test(event)), []);
        assert.strictEqual(db.commitTransaction.calledOnce, true);
    });
});
