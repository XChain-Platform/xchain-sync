/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const ClientApplier = require('../../../src/client/applier');
const replicaStats = require('../../../src/stats/engine.js');

const SQL_DIR = process.env.XCHAIN_INDEXER_SQL_PATH;
if(!SQL_DIR) throw new Error('XCHAIN_INDEXER_SQL_PATH is required');
const SOURCE_ROOTS = [
    path.join(SQL_DIR, '..'),
    path.join(__dirname, '..', '..', '..', '..', 'xchain-indexer', 'src')
];
const SOURCE_ROOT = SOURCE_ROOTS.find(root => fs.existsSync(path.join(root, 'stats', 'engine.js')));
if(!SOURCE_ROOT) throw new Error('xchain-indexer stats engine is required');
const sourceStats = require(path.join(SOURCE_ROOT, 'stats', 'engine.js'));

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

function seedAddressEvent(venue, block){
    if(block !== 1) return;
    const index = addAction(venue, block, 1, 1, 'ADDRESS');
    venue.sql.insert('addresses', { action_index: index, status_id: STATUS.valid });
}

function seedTokenEvent(venue, block){
    if(block !== 2) return;
    const sql = venue.sql;
    const index = addAction(venue, block, 1, 1, 'ISSUE');
    sql.insert('issues', {
        action_index: index, tick_id: 1, max_supply: '1000', max_mint: '100',
        decimals: '0', mint_supply: '100', status_id: STATUS.valid
    });
    sql.insert('tokens', {
        id: 1, tick_id: 1, action_index: index, last_action_index: index,
        supply: '100', max_supply: '1000', max_mint: '100', decimals: 0, owner_id: 1
    });
    sql.insert('credits', { action_index: index, address_id: 1, tick_id: 1, amount: '100' });
    sql.insert('balances', { id: 1, address_id: 1, tick_id: 1, amount: '100' });
}

function seedOrderEvent(venue, block){
    const sql = venue.sql;
    if(block === 4){
        const index = addAction(venue, block, 1, 1, 'ORDER');
        sql.insert('markets', {
            id: 1, tick1_id: 0, tick2_id: 1, tick1_24hr_volume: '4',
            tick2_price: '2', tick2_24hr_change: '0.5', tick2_24hr_volume: '8'
        });
        sql.insert('orders', {
            action_index: index, give_coin_id: 1, give_tick_id: 1, give_amount: '10',
            get_coin_id: 1, get_tick_id: null, get_amount: '1',
            give_ownership: 0, get_ownership: 0, status_id: STATUS.valid
        });
        sql.insert('order_statuses', {
            action_index: index, order_action_index: index, status_id: STATUS.open
        });
    }
    if(block === 6){
        const index = addAction(venue, block, 1, 2, 'ORDER');
        sql.insert('orders', {
            action_index: index, give_coin_id: 1, give_tick_id: 2, give_amount: '3',
            get_coin_id: 1, get_tick_id: 1, get_amount: '6',
            give_ownership: 0, get_ownership: 0, status_id: STATUS.valid
        });
        sql.insert('order_statuses', {
            action_index: index, order_action_index: index, status_id: STATUS.open
        });
    }
    if(block === 23){
        const index = addAction(venue, block, 1, 2, 'ORDER_MATCH');
        sql.insert('order_matches', {
            action_index: index, give_action_index: actionIndex(4, 1), give_coin_id: 1,
            give_tick_id: 1, give_amount: '2', get_action_index: actionIndex(6, 1),
            get_coin_id: 1, get_tick_id: null, get_amount: '1',
            settlement_type: 'coinpay', status_id: STATUS.pendingCoinpay
        });
        sql.insert('coinpay_statuses', {
            action_index: index, coinpay_action_index: index, status_id: STATUS.pendingCoinpay
        });
    }
}

function seedDispenserEvent(venue, block){
    const sql = venue.sql;
    if(block === 5){
        const index = addAction(venue, block, 1, 2, 'DISPENSER');
        sql.insert('dispensers', {
            action_index: index, give_tick_id: 1, give_amount: '5', give_escrow: '25',
            give_ownership: 0, get_coin_id: 1, get_amount: '1', status_id: STATUS.valid
        });
        sql.insert('dispenser_statuses', {
            action_index: index, dispenser_action_index: index, status_id: STATUS.open
        });
    }
    if(block === 22){
        const index = addAction(venue, block, 2, 6, 'DISPENSE');
        sql.insert('dispenses', {
            action_index: index, dispenser_action_index: actionIndex(5, 1),
            give_tick_id: 1, give_amount: '5', get_coin_id: 1, get_amount: '1',
            destination_id: 6, status_id: STATUS.valid
        });
    }
    if(block === 30){
        const index = addAction(venue, block, 1, 2, 'DISPENSER');
        sql.insert('dispenser_statuses', {
            action_index: index, dispenser_action_index: actionIndex(5, 1),
            cancelled_by_id: 2, status_id: STATUS.cancelled
        });
    }
}

function seedSwapEvent(venue, block){
    const sql = venue.sql;
    if(block === 7){
        const index = addAction(venue, block, 1, 3, 'SWAP');
        sql.insert('swaps', {
            action_index: index, give_coin_id: 1, give_tick_id: 1, give_amount: '2',
            get_coin_id: 1, get_tick_id: 2, get_amount: '4', give_ownership: 0,
            get_ownership: 0, status_id: STATUS.valid
        });
        sql.insert('swap_statuses', {
            action_index: index, swap_action_index: index, status_id: STATUS.open
        });
    }
    if(block === 24){
        const index = addAction(venue, block, 1, 3, 'SWAP_MATCH');
        sql.insert('swap_matches', {
            action_index: index, give_action_index: actionIndex(7, 1), give_coin_id: 1,
            give_tick_id: 1, give_amount: '1', get_action_index: actionIndex(7, 1),
            get_coin_id: 1, get_tick_id: 2, get_amount: '2', status_id: STATUS.valid
        });
    }
}

function seedRewardEvent(venue, block){
    const sql = venue.sql;
    if(block === 8) sql.insert('validator_rewards', {
        id: 1, source_id: 1, signing_pubkey_id: 1, reward_type: 'anchor_bundle',
        round_reference: 7, round_qualifier: 0, amount: '3.5', block_index: 8
    });
    if(block === 9) sql.insert('validator_rewards', {
        id: 2, source_id: 2, signing_pubkey_id: 2, reward_type: 'anchor_bundle',
        round_reference: 7, round_qualifier: 0, amount: '2.5', block_index: 9
    });
    if(block === 25){
        sql.insert('anchor_reward_reconcile_log', {
            id: 1, anchor_action_index: null, reward_type: 'anchor_bundle',
            round_reference: 7, round_qualifier: 0, source_id: 2, signing_pubkey_id: 2,
            amount: '2.5', reward_block_index: 9, reward_derive_block_index: null,
            block_index: 25
        });
        sql.db.prepare('DELETE FROM validator_rewards WHERE id=?').run(2);
    }
}

function seedStakingEvent(venue, block){
    const sql = venue.sql;
    if(block === 10 || block === 11){
        const source = block === 10 ? 1 : 2;
        const index = addAction(venue, block, 1, source, 'STAKE');
        sql.insert('stakes', {
            action_index: index, source_id: source, version: 1, signing_pubkey_id: source,
            amount: block === 10 ? '100' : '50', status_id: STATUS.valid, block_index: block,
            activation_block: block === 10 ? 21 : 11, deactivation_block: null
        });
    }
    if(block === 26){
        const index = addAction(venue, block, 1, 1, 'UNSTAKE');
        sql.insert('unstakes', {
            action_index: index, source_id: 1, signing_pubkey_id: 1,
            cooldown_end_block: 32, amount: '100', status_id: STATUS.completed,
            block_index: 26
        });
        sql.db.prepare('UPDATE stakes SET deactivation_block=? WHERE action_index=?')
            .run(26, actionIndex(10, 1));
    }
    if(block === 27){
        addAction(venue, block, 1, 8, 'SLASH');
        sql.db.prepare('UPDATE stakes SET amount=? WHERE action_index=?')
            .run('0', actionIndex(11, 1));
        sql.insert('capability_slash_debits', {
            slash_action_index: actionIndex(27, 1), target_table: 'stakes',
            stake_action_index: actionIndex(11, 1), prev_amount: '50', amount: '50',
            block_index: 27
        });
    }
}

function seedContractEvent(venue, block){
    const sql = venue.sql;
    if(block === 12) addAction(venue, block, 1, 3, 'DEPLOY');
    if(block === 13){
        const index = addAction(venue, block, 1, 3, 'DEPLOY');
        sql.insert('contract_executions', {
            action_index: index, contract_index: index, caller_id: 3,
            method_name: 'constructor', gas_used: 10, gas_limit: 20,
            status_id: STATUS.valid, emitted_count: 0, block_index: 13
        });
    }
    if(block === 22) sql.insert('contracts', {
        action_index: actionIndex(12, 1), source_id: 3, code: 'return true',
        code_hash: 'deferred-code', api_version: 1, status_id: STATUS.valid,
        block_index: 22, cooldown_blocks: 10, meta_json: '{"ownerWithdraw":true}'
    });
    if(block === 28){
        const index = addAction(venue, block, 1, 4, 'EXECUTE');
        sql.insert('contract_executions', {
            action_index: index, contract_index: actionIndex(12, 1), caller_id: 4,
            method_name: 'accept', gas_used: 7, gas_limit: 20,
            status_id: STATUS.reverted, emitted_count: 0, block_index: 28
        });
    }
}

function seedGovernanceEvent(venue, block){
    const sql = venue.sql;
    if(block === 14){
        const index = addAction(venue, block, 1, 4, 'VOTE');
        sql.insert('polls', {
            action_index: index, block_index: 14, tick_id: 1, end_block: 29,
            options: '["yes","no"]', max_selections: 1, tally_mode: 'approval',
            weight_mode: 'flat', poll_status: 'open', status_id: STATUS.valid
        });
    }
    if(block === 15 || block === 23){
        const ordinal = block === 15 ? 1 : 2;
        const voter = block === 15 ? 5 : 6;
        const index = addAction(venue, block, ordinal, voter, 'VOTE');
        sql.insert('votes', {
            action_index: index, block_index: block, poll_index: actionIndex(14, 1),
            voter_address_id: voter, choice: block === 15 ? 0 : 1,
            share: '1', status_id: STATUS.valid
        });
    }
    if(block === 24){
        const index = addAction(venue, block, 2, 7, 'VOTE');
        sql.insert('vote_delegations', {
            action_index: index, block_index: 24, tick_id: 1,
            delegator_address_id: 7, delegate_address_id: 5, status_id: STATUS.valid
        });
    }
    if(block === 29){
        addAction(venue, block, 1, 4, 'VOTE');
        sql.db.prepare(
            "UPDATE polls SET poll_status='finalized', resolved_block=?, finalized_action_index=? " +
            'WHERE action_index=?'
        ).run(29, actionIndex(29, 1), actionIndex(14, 1));
    }
}

function seedSendEvent(venue, block){
    if(block !== 22) return;
    const sql = venue.sql;
    const index = addAction(venue, block, 1, 1, 'SEND');
    sql.insert('sends', {
        action_index: index, tick_id: 1, destination_id: 2,
        amount: '40', status_id: STATUS.valid, leg_ordinal: 0
    });
    sql.insert('debits', { action_index: index, address_id: 1, tick_id: 1, amount: '40' });
    sql.insert('credits', { action_index: index, address_id: 2, tick_id: 1, amount: '40' });
    sql.db.prepare('UPDATE balances SET amount=? WHERE address_id=? AND tick_id=?').run('60', 1, 1);
    sql.insert('balances', { id: 2, address_id: 2, tick_id: 1, amount: '40' });
}

function seedEvent(venue, block){
    seedAddressEvent(venue, block);
    seedTokenEvent(venue, block);
    seedOrderEvent(venue, block);
    seedDispenserEvent(venue, block);
    seedSwapEvent(venue, block);
    seedRewardEvent(venue, block);
    seedStakingEvent(venue, block);
    seedContractEvent(venue, block);
    seedGovernanceEvent(venue, block);
    seedSendEvent(venue, block);
    seedAttestEvent(venue, block);
}


function seedChain(venue, tip){
    for(let block = 1; block <= tip; block++){
        addBlock(venue, block);
        if(block <= 30) seedEvent(venue, block);
    }
}

function seedReady(venue){
    for(const name of READY_FAMILIES){
        venue.sql.insert('stats_counts', {
            scope: 'meta', bucket: name + '.ready', value: 1,
            last_index: 0, updated_block: 0
        });
    }
}

function seedAttestEvent(venue, block){
    if(block !== 24) return;
    venue.sql.insert('attest_validator_stats', {
        id: 1, validator_pubkey: 'validator-1', provider_id: 7,
        fulfilled_count: 4, missed_count: 1, slashed_count: 0,
        quality_score: '0.8', last_updated_block: 24
    });
}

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
    const ClientRollback = require('../../../src/client/rollback');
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

describe('replica stats equivalence @regression @tier1', function(){
    this.timeout(60000);

    it('matches source live, replica live, catch-up and rollback builds', async function(){
        const source30 = await buildLive(sourceStats, false, 30);
        const replicaLive = await buildLive(replicaStats, true, 30);
        const catchUp = await buildCatchUp();
        const rolled = await buildLive(replicaStats, true, 30);
        const source20 = await buildLive(sourceStats, false, 20);
        try {
            assertFixtureCoverage(source30);
            assertEquivalent(source30, replicaLive, 'replica live');
            assertEquivalent(source30, catchUp, 'replica catch-up');
            assertMismatchRejected(source30, replicaLive);

            await rollbackThroughClient(rolled);
            assertEquivalent(source20, rolled, 'replica rollback');
        } finally {
            source30.close();
            replicaLive.close();
            catchUp.close();
            rolled.close();
            source20.close();
        }
    });

    it('uses the current indexer schema and a distinct source engine', function(){
        assert.notStrictEqual(sourceStats, replicaStats);
        assert.strictEqual(path.dirname(require.resolve(path.join(SOURCE_ROOT, 'stats', 'engine.js'))),
            fs.realpathSync(path.join(SOURCE_ROOT, 'stats')));
        assert.ok(Number.isInteger(SCHEMA_VERSION.indexer));
    });
});
