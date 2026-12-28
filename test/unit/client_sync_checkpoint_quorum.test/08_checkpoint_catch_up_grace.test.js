/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md.
 *
 **********************************************************************
 * ClientSync: when the newest checkpoint is past the tip, the newest below-tip
 * checkpoint is compared when a local root exists, and a rootless one is catch-up
 * only inside a one-shot, durable grace of CHECKPOINT_FRESHNESS_BLOCKS from the
 * tip where it began.
 ********************************************************************/

const assert = require('assert');
const sinon  = require('sinon');
const crypto = require('crypto');
const axios  = require('axios');
const ClientSync   = require('../../../src/client/sync');
const Utility      = require('../../../src/util');
const HashVerifier = require('../../../src/client/hash_verifier');
const checkpoint   = require('../../../src/checkpoint');
const { withDbMixins } = require('../../helpers/db_mixins.js');

const ENVKEY = 'CHECKPOINT_VALIDATORS_BTC_REGTEST';
const MARK_KEY = 'catch_up_anchor_mark:indexer';

function makeSigner(){
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const spki = publicKey.export({ format: 'der', type: 'spki' });
    return { privateKey, pubkeyHex: spki.subarray(spki.length - 32).toString('hex') };
}
function signedCp(signer, o){
    const cp = Object.assign({
        chain: 'BTC', network: 'regtest', block_index: 990, block_hash: 'c0'.repeat(32),
        ledger_hash: 'a1'.repeat(32), actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
        checkpoint_seq: 9, snapshot_block: 984, state_root: 'd4'.repeat(32), state_root_version: 1,
        block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1
    }, o || {});
    cp.validator_signatures = [{ pubkey: signer.pubkeyHex,
        sig: crypto.sign(null, Buffer.from(checkpoint.canonicalCheckpoint(cp), 'utf8'), signer.privateKey).toString('hex') }];
    return cp;
}

let rootsByHeight, syncState, getStub, signer;
let rootReadFault;

function makeSync(){
    const db = {
        dbName: 'test_db', dbType: 'indexer',
        getLastBlock: sinon.stub().resolves(null),
        recordHalt: sinon.stub().resolves({ block_index: 0 }),
        getActiveHalt: sinon.stub().resolves(null),
        clearHalt: sinon.stub().resolves(1),
        getSyncState: sinon.stub().callsFake(async key => syncState.has(key) ? syncState.get(key) : null),
        setSyncState: sinon.stub().callsFake(async (key, value) => { syncState.set(key, value); }),
        deleteSyncState: sinon.stub().callsFake(async key => { syncState.delete(key); return true; }),
        doQuery: sinon.stub().callsFake(async (sql, params, conn, opts) => {
            if(sql.includes('state_tree_roots') && rootReadFault) {
                if(opts && opts.rethrow) throw rootReadFault;
                return [];
            }
            if(sql.includes('state_tree_roots')) return rootsByHeight[params[0]] ? [rootsByHeight[params[0]]] : [];
            return [];
        }),
        getStakeWeightsByCapability:     sinon.stub().resolves([]),
        getStakeWeightsByCapabilityAsOf: sinon.stub().resolves([])
    };
    const config = { SYNC_SOURCES: 'http://a:3006', VERIFY_RECOMPUTE: true,
        VERIFY_CHECKPOINT_QUORUM: true, CHECKPOINT_VERIFY_INTERVAL: 1,
        CHECKPOINT_FRESHNESS_BLOCKS: 500, CHECKPOINT_FRESHNESS_STRICT: true };
    const sync = new ClientSync('BTC', 'regtest', withDbMixins(db), { applyBlock: sinon.stub().resolves() },
        { rollback: sinon.stub().resolves() }, new HashVerifier(), config, new Utility());
    // One anchor verified at block 100, so strict freshness is armed and stale.
    sync._lastVerifiedCheckpointSeq = 4; sync._lastVerifiedCheckpointBlock = 100;
    return sync;
}

// Serve a quorum-valid latest checkpoint past every tip used here, plus one range row.
function serve(below){
    const latest = signedCp(signer, { block_index: 2000, snapshot_block: 1994, checkpoint_seq: 20 });
    getStub.callsFake(async (url) => {
        if(url.includes('/latest')) return { data: latest };
        if(url.includes('/range')) return { data: { checkpoints: below ? [below] : [] } };
        throw new Error('unexpected url ' + url);
    });
}

function belowTip(block, seq){
    return signedCp(signer, { block_index: block, snapshot_block: block - 6, checkpoint_seq: seq });
}

async function cycle(sync, tip, below){
    sync.lastAppliedBlock = tip;
    serve(below);
    await sync.verifyCheckpointQuorum();
}

function haltReason(sync){ return (sync.getHaltInfo() || {}).reason; }

function registerHooks(){
    beforeEach(function(){
        rootsByHeight = {}; syncState = new Map(); rootReadFault = null;
        signer = makeSigner();
        process.env[ENVKEY] = JSON.stringify([{ pubkey: signer.pubkeyHex, weight: '100', source: signer.pubkeyHex }]);
        getStub = sinon.stub(axios, 'get');
        sinon.stub(console, 'log'); sinon.stub(console, 'warn'); sinon.stub(console, 'error');
    });
    afterEach(function(){ sinon.restore(); delete process.env[ENVKEY]; });
}

describe('ClientSync: rootless catch-up grace under a past-tip checkpoint @regression', function(){
    registerHooks();

    it('HALTS when the below-tip checkpoint disagrees with the local root while the latest is past the tip', async function(){
        const sync = makeSync();
        rootsByHeight[990] = { state_root: 'ff'.repeat(32), block_merkle_root: 'e5'.repeat(32) };
        await cycle(sync, 1000, belowTip(990, 9));
        assert.strictEqual(haltReason(sync), 'checkpoint-quorum-divergence');
    });

    it('anchors a below-tip checkpoint that matches the local root while the latest is past the tip', async function(){
        const sync = makeSync();
        const below = belowTip(990, 9);
        rootsByHeight[990] = { state_root: below.state_root, block_merkle_root: below.block_merkle_root };
        await cycle(sync, 1000, below);
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(sync._lastVerifiedCheckpointBlock, 990);
    });

    it('records a durable grace mark at the first rootless below-tip cycle without halting', async function(){
        const sync = makeSync();
        await cycle(sync, 1000, belowTip(990, 9));
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(syncState.get(MARK_KEY), '1000');
    });

    it('does not grant catch-up grace when the local-root read fails', async function(){
        const sync = makeSync();
        rootReadFault = new Error('state root read failed');
        await cycle(sync, 1000, belowTip(990, 9));
        assert.strictEqual(haltReason(sync), 'checkpoint-freshness-stale');
        assert.strictEqual(syncState.has(MARK_KEY), false);
    });

    it('keeps the grace while the tip stays within one freshness bound of the mark', async function(){
        const sync = makeSync();
        await cycle(sync, 1000, belowTip(990, 9));
        await cycle(sync, 1500, belowTip(1490, 10));
        assert.strictEqual(sync.isHalted(), false);
    });

    it('HALTS once rootless below-tip cycles carry the tip past the grace', async function(){
        const sync = makeSync();
        await cycle(sync, 1000, belowTip(990, 9));
        await cycle(sync, 1501, belowTip(1490, 10));
        assert.strictEqual(haltReason(sync), 'checkpoint-freshness-stale');
    });
});

describe('ClientSync: the rootless catch-up grace is durable and one-shot @regression', function(){
    registerHooks();

    it('does not renew the grace across a restart', async function(){
        await cycle(makeSync(), 1000, belowTip(990, 9));
        const restarted = makeSync();
        await cycle(restarted, 1501, belowTip(1490, 10));
        assert.strictEqual(haltReason(restarted), 'checkpoint-freshness-stale');
    });

    it('clears the grace mark when a below-tip checkpoint verifies', async function(){
        const sync = makeSync();
        await cycle(sync, 1000, belowTip(990, 9));
        const rooted = belowTip(1490, 10);
        rootsByHeight[1490] = { state_root: rooted.state_root, block_merkle_root: rooted.block_merkle_root };
        await cycle(sync, 1495, rooted);
        assert.strictEqual(sync._lastVerifiedCheckpointBlock, 1490);
        assert.strictEqual(syncState.has(MARK_KEY), false);
        await cycle(sync, 1950, belowTip(1940, 11));
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(syncState.get(MARK_KEY), '1950');
    });

    it('counts a rootless cycle as unanchored when the grace mark cannot be read', async function(){
        const sync = makeSync();
        sync.db.getSyncState = sinon.stub().rejects(new Error('sync_state unreadable'));
        await cycle(sync, 1000, belowTip(990, 9));
        assert.strictEqual(haltReason(sync), 'checkpoint-freshness-stale');
    });
});
