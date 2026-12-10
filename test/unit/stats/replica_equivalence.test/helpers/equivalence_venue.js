/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const fs = require('fs');
const path = require('path');

const SIBLING_SOURCE_ROOT = path.join(__dirname, '..', '..', '..', '..', '..', '..',
    'xchain-indexer', 'src');
const SQL_DIR = process.env.XCHAIN_INDEXER_SQL_PATH || path.join(SIBLING_SOURCE_ROOT, 'sql');
const SOURCE_ROOTS = Array.from(new Set([
    path.join(SQL_DIR, '..'),
    SIBLING_SOURCE_ROOT
]));
const SOURCE_ROOT = SOURCE_ROOTS.find(root => fs.existsSync(path.join(root, 'stats', 'engine.js')));
const EQUIVALENCE_UNAVAILABLE_REASON = !fs.existsSync(SQL_DIR)
    ? 'xchain-indexer SQL directory not found at ' + SQL_DIR
    : (!SOURCE_ROOT ? 'xchain-indexer stats engine not found under ' + SOURCE_ROOTS.join(' or ') : null);
const EQUIVALENCE_AVAILABLE = EQUIVALENCE_UNAVAILABLE_REASON === null;
const REQUIRE_SIBLINGS = process.env.XCHAIN_REQUIRE_SIBLINGS === '1';
const sourceStats = EQUIVALENCE_AVAILABLE
    ? require(path.join(SOURCE_ROOT, 'stats', 'engine.js'))
    : null;

function requireEquivalenceVenue(context){
    if(EQUIVALENCE_AVAILABLE) return true;
    if(REQUIRE_SIBLINGS)
        throw new Error('XCHAIN_REQUIRE_SIBLINGS=1 but ' + EQUIVALENCE_UNAVAILABLE_REASON);
    context.test.title += ' (skipped: ' + EQUIVALENCE_UNAVAILABLE_REASON + ')';
    context.skip();
    return false;
}

const TABLE_FILES = [
    'blocks.sql', 'transactions.sql', 'actions.sql',
    'index_statuses.sql', 'index_coins.sql', 'index_tickers.sql', 'index_addresses.sql',
    'index_actions.sql', 'index_transactions.sql',
    'addresses.sql', 'issues.sql', 'sends.sql', 'balances.sql', 'credits.sql', 'debits.sql',
    'escrows.sql', 'tokens.sql', 'dispensers.sql', 'dispenses.sql',
    'dispenser_statuses.sql', 'dispenser_edits.sql', 'markets.sql', 'orders.sql',
    'order_statuses.sql', 'order_matches.sql', 'coinpay_statuses.sql', 'swaps.sql',
    'swap_statuses.sql', 'swap_edits.sql', 'swap_matches.sql', 'validator_rewards.sql',
    'anchor_reward_reconcile_log.sql', 'stakes.sql', 'unstakes.sql',
    'capability_slash_debits.sql', 'attest_validator_stats.sql', 'contracts.sql',
    'contract_stakes.sql', 'contract_executions.sql', 'contract_state.sql',
    'contract_emissions.sql', 'deposits.sql', 'withdrawals.sql', 'polls.sql', 'votes.sql',
    'vote_delegations.sql', 'stats_counts.sql', 'stats_members.sql', 'stats_token.sql',
    'stats_address.sql', 'stats_dispenser.sql', 'stats_market.sql'
];
const STATS_TABLES = [
    'stats_counts', 'stats_members', 'stats_token',
    'stats_address', 'stats_dispenser', 'stats_market'
];
const READY_FAMILIES = [
    'address', 'contract', 'dispense_week', 'dispenser', 'execution', 'governance',
    'market', 'order', 'reward', 'staking', 'swap', 'token'
];
const ORDER_BY = {
    stats_counts: 'scope, bucket', stats_members: 'scope, entity_id', stats_token: 'tick_id',
    stats_address: 'source_id', stats_dispenser: 'dispenser_action_index', stats_market: 'market_id'
};
const MONDAY = Date.UTC(2026, 0, 5) / 1000;
const STATUS = Object.freeze({
    valid: 1, invalid: 2, open: 3, complete: 4, cancelled: 5,
    pendingCoinpay: 6, fulfilled: 7, expired: 8, reverted: 9,
    completed: 10, refused: 11
});

function toSqlite(ddl){
    return ddl
        .replace(/\)\s*ENGINE=[^;]*;/g, ');')
        .replace(/\bAUTO_INCREMENT\b/g, '')
        .replace(/\b(BIG|TINY|SMALL|MEDIUM)?INT(\s*\(\d+\))?\s+UNSIGNED\b/gi, 'INTEGER')
        .replace(/\b(BIG|TINY|SMALL|MEDIUM)INT(\s*\(\d+\))?\b/gi, 'INTEGER')
        .replace(/\bMEDIUMTEXT\b/gi, 'TEXT')
        .replace(/\bLONGTEXT\b/gi, 'TEXT')
        .replace(/\bCHARACTER\s+SET\s+\w+\s*/gi, '')
        .replace(/\bCOLLATE\s+\w+\s*/gi, '')
        .replace(/\bENUM\s*\([^)]*\)/gi, 'TEXT')
        .replace(/^\s*CREATE\s+(FULLTEXT\s+|UNIQUE\s+)?INDEX[^;]*;\s*$/gim, '');
}

function makeVenue(){
    const { DatabaseSync } = require('node:sqlite');
    const sqlite = new DatabaseSync(':memory:');
    for(const file of TABLE_FILES){
        const configured = path.join(SQL_DIR, file);
        const source = fs.existsSync(configured) ? configured : path.join(SOURCE_ROOT, 'sql', file);
        sqlite.exec(toSqlite(fs.readFileSync(source, 'utf8')));
    }
    const sql = {
        db: sqlite,
        insert(table, row){
            const columns = Object.keys(row);
            sqlite.prepare('INSERT INTO ' + table + ' (' + columns.join(',') + ') VALUES (' +
                columns.map(() => '?').join(',') + ')').run(...columns.map(column => row[column]));
        },
        rows(statement, args){
            return sqlite.prepare(statement).all(...(args || [])).map(row => Object.assign({}, row));
        }
    };
    const query = async (statement, args) => {
        const text = statement.replace(/\s+COLLATE\s+utf8(?:mb4)?_bin/gi, ' COLLATE BINARY');
        const prepared = sqlite.prepare(text);
        if(/^\s*(SELECT|WITH)\b/i.test(text))
            return prepared.all(...(args || [])).map(row => Object.assign({}, row));
        prepared.run(...(args || []));
        return [];
    };
    const db = {
        dbType: 'indexer',
        doQuery: query,
        doQueryStrict: query,
        beginTransaction: async () => true,
        commitTransaction: async () => true,
        rollbackTransaction: async () => true
    };
    seedLookups(sql);
    return { db, sql, close(){ sqlite.close(); } };
}

function seedLookups(sql){
    const statuses = [
        [STATUS.valid, 'valid'],
        [STATUS.invalid, 'invalid: insufficient funds'],
        [STATUS.open, 'open'],
        [STATUS.complete, 'complete'],
        [STATUS.cancelled, 'cancelled'],
        [STATUS.pendingCoinpay, 'pending_coinpay'],
        [STATUS.fulfilled, 'fulfilled'],
        [STATUS.expired, 'expired'],
        [STATUS.reverted, 'reverted'],
        [STATUS.completed, 'completed'],
        [STATUS.refused, 'refused']
    ];
    for(const [id, status] of statuses) sql.insert('index_statuses', { id, status });
    sql.insert('index_actions', { id: 1, action: 'ACCEPT' });
    sql.insert('index_coins', { id: 1, coin: 'TBTC' });
    sql.insert('index_coins', { id: 2, coin: 'TLTC' });
    sql.insert('index_tickers', { id: 1, tick: 'ALL', block_index: 2 });
    sql.insert('index_tickers', { id: 2, tick: 'OTHER', block_index: 4 });
    for(let id = 1; id <= 8; id++)
        sql.insert('index_addresses', { id, address: 'mAcceptance' + id, block_index: 1 });
}

function actionIndex(block, ordinal){
    return block * 100 + ordinal;
}

function addBlock(venue, block){
    venue.sql.insert('blocks', {
        id: block,
        block_index: block,
        block_time: MONDAY + ((block - 1) * 86400)
    });
}

function addAction(venue, block, ordinal, sourceId = 1, data = 'ACCEPT'){
    const index = actionIndex(block, ordinal);
    venue.sql.insert('transactions', {
        tx_index: index,
        block_index: block,
        tx_hash_id: index,
        source_id: sourceId,
        fee: 1,
        data
    });
    venue.sql.insert('actions', {
        action_index: index,
        block_index: block,
        tx_index: index,
        tx_vout: ordinal,
        action_id: 1,
        action_format: 0,
        source_id: sourceId
    });
    return index;
}

module.exports = {
    SQL_DIR, SOURCE_ROOTS, SOURCE_ROOT, sourceStats,
    EQUIVALENCE_AVAILABLE, EQUIVALENCE_UNAVAILABLE_REASON, requireEquivalenceVenue,
    TABLE_FILES, STATS_TABLES, READY_FAMILIES, ORDER_BY, MONDAY, STATUS,
    toSqlite, makeVenue, seedLookups, actionIndex, addBlock, addAction
};
