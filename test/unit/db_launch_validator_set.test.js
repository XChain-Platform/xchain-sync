/*********************************************************************
 *
 * Copyright (c) 2025-2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC - https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 ********************************************************************/

'use strict';

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { makeTestDatabase } = require('./support/fake_db');
const gateCore = require('../../src/consensus/gate_registry/core.js');
const launchSet = require('../../src/consensus/gates/launch_validator_set.js');

const GENESIS = 980200;
const OUTSIDER = 'ff'.repeat(32);

function makeUtil(){
    return {
        isNull: (value) => value === null || value === undefined,
        throwError: (message) => { throw new Error(message); },
        sleep: async () => {},
        logError: () => {},
    };
}

function makeDb(network){
    const { DatabaseSync } = require('node:sqlite');
    const sql = new DatabaseSync(':memory:');
    sql.exec(`
        CREATE TABLE index_pubkeys (id INTEGER PRIMARY KEY, pubkey TEXT NOT NULL);
        CREATE TABLE index_addresses (id INTEGER PRIMARY KEY, address TEXT NOT NULL);
        CREATE TABLE stakes (
            action_index INTEGER, source_id INTEGER, signing_pubkey_id INTEGER,
            amount TEXT, status_id INTEGER, activation_block INTEGER,
            deactivation_block INTEGER
        );
        CREATE TABLE delegations (
            source_id INTEGER, signing_pubkey_id INTEGER, status_id INTEGER,
            activation_block INTEGER, deactivation_block INTEGER
        );
        CREATE TABLE stake_key_revocations (
            source_id INTEGER, signing_pubkey_id INTEGER, status_id INTEGER,
            deactivation_block INTEGER, action_index INTEGER
        );
        CREATE TABLE capability_slash_events (
            signing_pubkey_id INTEGER, block_index INTEGER
        );
        CREATE TABLE capability_slash_debits (
            stake_action_index INTEGER, amount TEXT, target_table TEXT,
            block_index INTEGER
        );
    `);
    const pubkeys = [...launchSet.launchValidatorPubkeys(), OUTSIDER];
    const addPubkey = sql.prepare('INSERT INTO index_pubkeys (id, pubkey) VALUES (?, ?)');
    const addAddress = sql.prepare('INSERT INTO index_addresses (id, address) VALUES (?, ?)');
    const addStake = sql.prepare(
        'INSERT INTO stakes (action_index, source_id, signing_pubkey_id, amount, status_id, activation_block) VALUES (?, ?, ?, ?, 1, ?)');
    pubkeys.forEach((pubkey, index) => {
        const id = index + 1;
        addPubkey.run(id, pubkey);
        addAddress.run(id, 'source-' + id);
        addStake.run(id, id, id, pubkey === OUTSIDER ? '5000' : '1000', GENESIS);
    });

    const db = makeTestDatabase('replica_db', 'u', 'p', makeUtil(), 'indexer');
    db.config = { COIN: 'BTC', NETWORK: network };
    db.getStatusId = async () => 1;
    db.doQueryStrict = async (query, args) => sql.prepare(
        query.replace(/ COLLATE utf8_bin/g, '')
    ).all(...(args || [])).map(row => Object.assign({}, row));
    return db;
}

async function weightSets(db, height){
    return {
        live: await db.getStakeWeightsByCapability(
            'oracle_publish', height, '1000', 1000, 'BTC', db.config.NETWORK),
        historical: await db.getStakeWeightsByCapabilityAsOf(
            'oracle_publish', height, '1000', 1000, 'BTC', db.config.NETWORK),
    };
}

describe('mainnet launch validator set activation @regression @tier1', function(){
    it('pins five keys and starts at BTC 980200 only on mainnet', function(){
        assert.strictEqual(launchSet.launchValidatorPubkeys().length, 5);
        assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'mainnet' }, GENESIS - 1), false);
        assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'mainnet' }, GENESIS), true);
        assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'testnet' }, GENESIS), false);
        assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'regtest' }, GENESIS), false);
    });

    it('fails closed on an unparseable mainnet height and stays open on test networks', function(){
        const unknownHeights = [null, undefined, NaN, Infinity, -Infinity, '', 'unknown', Symbol('height')];
        for(const height of unknownHeights){
            assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'mainnet' }, height), true);
            assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'testnet' }, height), false);
            assert.strictEqual(launchSet.isLaunchValidatorSetActive({ NETWORK: 'regtest' }, height), false);
        }
    });
});

function registerLaunchWeightBoundaryTests(){
    it('excludes a higher-stake outsider from live and historical weights', async function(){
        const sets = await weightSets(makeDb('mainnet'), GENESIS);
        for(const rows of Object.values(sets)){
            assert.strictEqual(rows.length, 5);
            assert.deepStrictEqual(rows.map(row => row.pubkey).sort(),
                launchSet.launchValidatorPubkeys().slice().sort());
            assert.strictEqual(rows.some(row => row.pubkey === OUTSIDER), false);
            assert.deepStrictEqual(rows.map(row => row.weight), ['1000', '1000', '1000', '1000', '1000']);
        }
    });

    it('keeps the five launch keys and refuses a sixth staked validator at every mainnet boundary', async function(){
        const lift = launchSet.LAUNCH_VALIDATOR_SET_LIFT_HEIGHT;
        assert.strictEqual(lift.mainnet, gateCore.UNARMED,
            'the launch restriction must have no lift height');
        assert.deepStrictEqual(Object.keys(lift).sort(), ['mainnet', 'regtest', 'testnet']);

        const expected = launchSet.launchValidatorPubkeys().slice().sort();
        const heights = [982499, 982499 + 1, 1100000, gateCore.UNARMED - 1];
        for(const height of heights){
            const sets = await weightSets(makeDb('mainnet'), height);
            assert.strictEqual(launchSet.isLaunchValidator({ NETWORK: 'mainnet' }, height, OUTSIDER), false);
            for(const pubkey of expected)
                assert.strictEqual(launchSet.isLaunchValidator({ NETWORK: 'mainnet' }, height, pubkey), true);
            for(const rows of Object.values(sets)){
                assert.strictEqual(rows.length, 5);
                assert.deepStrictEqual(rows.map(row => row.pubkey).sort(), expected);
                assert.strictEqual(rows.some(row => row.pubkey === OUTSIDER), false);
                assert.deepStrictEqual(rows.map(row => row.weight), ['1000', '1000', '1000', '1000', '1000']);
            }
        }
    });
}

function registerLaunchWeightBehaviorTests(){
    it('leaves testnet weights open', async function(){
        const sets = await weightSets(makeDb('testnet'), GENESIS);
        for(const rows of Object.values(sets)){
            assert.strictEqual(rows.length, 6);
            assert.strictEqual(rows.some(row => row.pubkey === OUTSIDER && row.weight === '5000'), true);
        }
    });

    it('opens both weight paths at a fixture lift height', async function(){
        const registry = gateCore.registry;
        const base = registry.overlay;
        registry.setReadOverlay((key, value) => {
            const read = base(key, value);
            if(key !== 'launch_validator_set.LAUNCH_VALIDATOR_SET_LIFT_HEIGHT') return read;
            return Object.freeze(Object.assign({}, read, { 'BTC:mainnet': GENESIS + 2 }));
        });
        try {
            const db = makeDb('mainnet');
            const before = await weightSets(db, GENESIS + 1);
            const atLift = await weightSets(db, GENESIS + 2);
            assert.strictEqual(before.live.length, 5);
            assert.strictEqual(before.historical.length, 5);
            assert.strictEqual(atLift.live.length, 6);
            assert.strictEqual(atLift.historical.length, 6);
        } finally {
            registry.setReadOverlay(base);
        }
    });

    it('keeps the launch gate wrapper logic identical to the indexer', function(){
        const indexer = path.join(__dirname,
            '../../../xchain-indexer/src/consensus/gates/launch_validator_set.js');
        if(!fs.existsSync(indexer)) this.skip();
        const local = path.join(__dirname, '../../src/consensus/gates/launch_validator_set.js');
        const ours = fs.readFileSync(local, 'utf8')
            .replace(/\bchainContext\b/g, 'config')
            .replace(/\bconst (network|pubkeys|marks|expression)\b/g, 'let $1');
        assert.strictEqual(ours, fs.readFileSync(indexer, 'utf8'));
    });
}

describe('mainnet launch validator set weights @regression @tier1', function(){
    registerLaunchWeightBoundaryTests();
    registerLaunchWeightBehaviorTests();
});
