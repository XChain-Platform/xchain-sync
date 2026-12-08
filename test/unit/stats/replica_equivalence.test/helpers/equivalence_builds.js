/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const assert = require('assert');
const ClientApplier = require('../../../../../src/client/applier');
const replicaStats = require('../../../../../src/stats/engine.js');
const { STATS_TABLES, ORDER_BY, makeVenue, actionIndex, addBlock } = require('./equivalence_venue');
const { seedEvent, seedReady } = require('./equivalence_seed');

function semanticRows(venue, table){
    return venue.sql.rows('SELECT * FROM ' + table + ' ORDER BY ' + ORDER_BY[table]).map(row => {
        const normalized = {};
        for(const [column, value] of Object.entries(row)){
            if(column === 'updated_block') continue;
            if(table === 'stats_counts' && column === 'last_index') continue;
            normalized[column] = value == null ? null : String(value);
        }
        return normalized;
    });
}

function assertEquivalent(expected, actual, label){
    for(const table of STATS_TABLES){
        const left = semanticRows(expected, table);
        const right = semanticRows(actual, table);
        if(table === 'stats_counts'){
            const scopes = Array.from(new Set(left.concat(right).map(row => row.scope))).sort();
            for(const scope of scopes) assert.deepStrictEqual(
                right.filter(row => row.scope === scope),
                left.filter(row => row.scope === scope),
                label + ' ' + table + ' scope ' + scope
            );
        } else {
            assert.deepStrictEqual(right, left, label + ' ' + table);
        }
    }
}

function assertFixtureCoverage(venue){
    for(const table of STATS_TABLES)
        assert.ok(semanticRows(venue, table).length > 0, table + ' was not exercised');
    const scopes = new Set(semanticRows(venue, 'stats_counts').map(row => row.scope));
    for(const scope of [
        'contract_status', 'dispense_week_valid', 'exec_status', 'gov',
        'order_state', 'reward_type_count', 'stake_rows', 'swap_state', 'total'
    ]) assert.ok(scopes.has(scope), 'missing stats scope ' + scope + '; got ' +
        Array.from(scopes).sort().join(','));
}

function assertMismatchRejected(reference, candidate){
    const count = candidate.sql.rows(
        "SELECT value FROM stats_counts WHERE scope='total' AND bucket='tokens'")[0];
    candidate.sql.db.prepare(
        "UPDATE stats_counts SET value='999' WHERE scope='total' AND bucket='tokens'").run();
    assert.throws(
        () => assertEquivalent(reference, candidate, 'counter mutation'),
        error => error.message.includes('stats_counts scope total')
    );
    candidate.sql.db.prepare(
        "UPDATE stats_counts SET value=? WHERE scope='total' AND bucket='tokens'").run(count.value);

    const market = candidate.sql.rows('SELECT price_num FROM stats_market WHERE market_id=1')[0];
    candidate.sql.db.prepare("UPDATE stats_market SET price_num='999' WHERE market_id=1").run();
    assert.throws(
        () => assertEquivalent(reference, candidate, 'market mutation'),
        error => error.message.includes('stats_market')
    );
    candidate.sql.db.prepare('UPDATE stats_market SET price_num=? WHERE market_id=1')
        .run(market.price_num);
}

function makeLiveApplier(venue){
    const applier = Object.create(ClientApplier.prototype);
    Object.assign(applier, {
        db: venue.db,
        coinTicker: 'BTC',
        network: 'regtest',
        applyUpdatedRows: async () => {},
        mirrorAnchorRewardReconcile: async () => {},
        maybeRederiveEscrow: async () => {},
        updateBlockStateCommitment: async () => {}
    });
    return applier;
}

async function buildLive(engine, useReplicaHook, tip){
    const venue = makeVenue();
    seedReady(venue);
    const applier = useReplicaHook ? makeLiveApplier(venue) : null;
    for(let block = 1; block <= tip; block++){
        addBlock(venue, block);
        seedEvent(venue, block);
        if(applier) await applier.applyIndexerBlockState({ block_index: block }, {});
        else await engine.refreshForBlock(venue.db, block, { coin: 'BTC', network: 'regtest' });
    }
    return venue;
}

async function buildCatchUp(){
    const venue = makeVenue();
    seedReady(venue);
    const applier = makeLiveApplier(venue);
    for(let block = 1; block <= 10; block++){
        addBlock(venue, block);
        seedEvent(venue, block);
        await applier.applyIndexerBlockState({ block_index: block }, {});
    }
    for(let block = 11; block <= 30; block++){
        addBlock(venue, block);
        seedEvent(venue, block);
    }
    const tables = {
        markets: venue.sql.rows('SELECT * FROM markets ORDER BY id'),
        attest_validator_stats: venue.sql.rows('SELECT * FROM attest_validator_stats ORDER BY id')
    };
    assert.ok(tables.markets.length > 0, 'catch-up markets dump is empty');
    assert.ok(tables.attest_validator_stats.length > 0, 'catch-up attest dump is empty');
    const ctx = { coin: 'BTC', network: 'regtest', asOfBlock: 30, db: venue.db };
    await replicaStats.refreshRange(venue.db, 11, 30, ctx);
    await replicaStats.refreshFromDump(venue.db, tables, ctx);
    return venue;
}

function purgeOrphans(venue, fromBlock){
    const sql = venue.sql;
    assert.strictEqual(fromBlock, 21);
    sql.db.prepare('UPDATE balances SET amount=? WHERE address_id=? AND tick_id=?').run('100', 1, 1);
    sql.db.prepare('DELETE FROM balances WHERE address_id=? AND tick_id=?').run(2, 1);
    sql.db.prepare('UPDATE stakes SET deactivation_block=NULL WHERE action_index=?')
        .run(actionIndex(10, 1));
    sql.db.prepare('UPDATE stakes SET amount=? WHERE action_index=?')
        .run('50', actionIndex(11, 1));
    sql.db.prepare("UPDATE polls SET poll_status='open', resolved_block=NULL, " +
        'finalized_action_index=NULL WHERE resolved_block>=?').run(fromBlock);
    sql.insert('validator_rewards', {
        id: 2, source_id: 2, signing_pubkey_id: 2, reward_type: 'anchor_bundle',
        round_reference: 7, round_qualifier: 0, amount: '2.5', block_index: 9
    });
    const actionTables = [
        'sends', 'credits', 'debits', 'dispenses', 'dispenser_statuses', 'dispenser_edits',
        'orders', 'order_statuses', 'order_matches', 'coinpay_statuses', 'swaps',
        'swap_statuses', 'swap_edits', 'swap_matches', 'addresses', 'issues'
    ];
    for(const table of actionTables) sql.db.prepare(
        'DELETE FROM ' + table + ' WHERE action_index IN ' +
        '(SELECT action_index FROM actions WHERE block_index>=?)').run(fromBlock);
    for(const [table, column] of [
        ['contracts', 'block_index'], ['contract_stakes', 'block_index'],
        ['contract_executions', 'block_index'], ['unstakes', 'block_index'],
        ['capability_slash_debits', 'block_index'], ['anchor_reward_reconcile_log', 'block_index'],
        ['votes', 'block_index'], ['vote_delegations', 'block_index']
    ]) sql.db.prepare('DELETE FROM ' + table + ' WHERE ' + column + '>=?').run(fromBlock);
    sql.db.prepare('DELETE FROM attest_validator_stats WHERE last_updated_block>=?').run(fromBlock);
    sql.db.prepare('DELETE FROM actions WHERE block_index>=?').run(fromBlock);
    sql.db.prepare('DELETE FROM transactions WHERE block_index>=?').run(fromBlock);
    sql.db.prepare('DELETE FROM blocks WHERE block_index>=?').run(fromBlock);
}

function makeRollbackDb(venue, events){
    const query = venue.db.doQuery;
    let phase = 'collect';
    return {
        dbType: 'indexer',
        doQuery(statement, args){
            if(phase === 'rollback') return Promise.resolve([]);
            return query(statement, args);
        },
        doQueryStrict: query,
        getFirstActionIndex: async () => actionIndex(22, 1),
        getLastBlock: async () => 30,
        getStatusId: async () => null,
        beginTransaction: async () => {
            phase = 'rollback';
            purgeOrphans(venue, 21);
            events.push('purge');
            return true;
        },
        commitTransaction: async () => true,
        rollbackTransaction: async () => true,
        applyStats(){ phase = 'apply'; }
    };
}

async function rollbackThroughClient(venue){
    const ClientRollback = require('../../../../../src/client/rollback');
    const events = [];
    const db = makeRollbackDb(venue, events);
    const rollback = new ClientRollback(db, {
        startTimer: () => 0,
        getTimer: () => '0ms'
    }, 'bitcoin', 'regtest');
    rollback.blockTables = [];
    rollback.indexTables = [];
    rollback.dataTables = [];

    const collectRange = replicaStats.collectRange;
    const applyRollback = replicaStats.applyRollback;
    let collected;
    replicaStats.collectRange = async (...args) => {
        events.push('collect');
        assert.deepStrictEqual(args.slice(1), [21, 30, { coin: 'BTC', network: 'regtest' }]);
        collected = await collectRange(...args);
        return collected;
    };
    replicaStats.applyRollback = async (...args) => {
        events.push('apply');
        assert.strictEqual(args[1], collected);
        assert.deepStrictEqual(args.slice(2), [20, { coin: 'BTC', network: 'regtest' }]);
        db.applyStats();
        return applyRollback(...args);
    };
    try {
        await rollback.rollbackIndexer(21);
    } finally {
        replicaStats.collectRange = collectRange;
        replicaStats.applyRollback = applyRollback;
    }
    assert.deepStrictEqual(events, ['collect', 'purge', 'apply']);
}

module.exports = { semanticRows, assertEquivalent, assertFixtureCoverage, assertMismatchRejected, makeLiveApplier, buildLive, buildCatchUp, purgeOrphans, makeRollbackDb, rollbackThroughClient };
