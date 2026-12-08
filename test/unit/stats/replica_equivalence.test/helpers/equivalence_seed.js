/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const { READY_FAMILIES, STATUS, actionIndex, addBlock, addAction } = require('./equivalence_venue');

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

module.exports = { seedAddressEvent, seedTokenEvent, seedOrderEvent, seedDispenserEvent, seedSwapEvent, seedRewardEvent, seedStakingEvent, seedContractEvent, seedGovernanceEvent, seedSendEvent, seedEvent, seedChain, seedReady, seedAttestEvent };
