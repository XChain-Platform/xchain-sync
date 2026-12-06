/*********************************************************************
 *
 * Copyright © 2025-2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC - https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 **********************************************************************
 *
 * XChain Sync - superseding checkpoint verification and following
 *
 ********************************************************************/

'use strict';

const assert = require('assert');
const crypto = require('crypto');
const checkpoint = require('../../../src/checkpoint');
const ClientSync = require('../../../src/client/sync');
const gateRegistry = require('../../../src/consensus/gate_registry');

const RULES_DIGEST = 'ab'.repeat(32);
const CHECKPOINT_SUPERSEDE_KEY =
    'checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION';

function makeSigner(){
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const spki = publicKey.export({ format: 'der', type: 'spki' });
    return { privateKey, pubkey: spki.subarray(spki.length - 32).toString('hex') };
}

function checkpointAt(overrides){
    return Object.assign({
        chain: 'BTC', network: 'regtest', block_index: 120,
        block_hash: 'c0'.repeat(32), ledger_hash: 'a1'.repeat(32),
        actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
        checkpoint_seq: 12, snapshot_block: 120,
        state_root: 'd4'.repeat(32), state_root_version: 1,
        block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1,
        validator_signatures: [],
    }, overrides || {});
}

function sign(cp, signer){
    cp.validator_signatures = [{
        pubkey: signer.pubkey,
        sig: crypto.sign(null, Buffer.from(checkpoint.canonicalCheckpoint(cp), 'utf8'),
            signer.privateKey).toString('hex'),
    }];
    return cp;
}

// A ClientSync stub whose range fetch returns `range` and whose attestation of
// the `diverging` step reports a divergence, recording each step it attests.
function syncOverRange(range, diverging, visited){
    return Object.assign(Object.create(ClientSync.prototype), {
        chain: 'BTC', coinTicker: 'BTC', network: 'regtest', lastAppliedBlock: 120,
        config: {}, sources: ['source'],
        checkpointRootsMatchLocal: async () => ({ status: 'match', mismatches: [] }),
        fetchCheckpointRange: async () => ({ chain: range }),
        attestRotationStep: async (next) => {
            visited.push(next.checkpoint_seq);
            if(next === diverging)
                return { verdict: 'divergence', mismatches: [{ field: 'checkpoint_quorum' }] };
            return null;
        },
    });
}

describe('Checkpoint supersession @regression', function(){
    it('verifies a superseding checkpoint with the gated suffix inside the EQUIV wrapper', function(){
        const signer = makeSigner();
        const cp = checkpointAt({ supersedes_from: 100, rules_digest: RULES_DIGEST });
        const rootSuffix = '|' + cp.state_root + '|1|' + cp.block_merkle_root + '|1';
        const raw = 'XCHECKPOINT|BTC|regtest|120|' + cp.block_hash + '|' + cp.ledger_hash +
            '|' + cp.actions_hash + '|' + cp.contract_hash + '|12|120' + rootSuffix +
            '|SUPERSEDE|100|' + RULES_DIGEST;
        const expected = 'EQUIV|XCHECKPOINT|BTC|regtest|120|12|0||' + raw;

        assert.strictEqual(checkpoint.canonicalCheckpoint(cp), expected);
        sign(cp, signer);
        const result = checkpoint.verifyCheckpoint(cp,
            [{ pubkey: signer.pubkey, weight: '100', source: 'validator-1' }]);
        assert.strictEqual(result.valid, true);
        assert.strictEqual(result.canonical, expected);
    });

    it('keeps a plain checkpoint byte-identical to the pre-supersession canonical', function(){
        const cp = checkpointAt();
        const raw = 'XCHECKPOINT|BTC|regtest|120|' + cp.block_hash + '|' + cp.ledger_hash +
            '|' + cp.actions_hash + '|' + cp.contract_hash + '|12|120|' +
            cp.state_root + '|1|' + cp.block_merkle_root + '|1';

        assert.strictEqual(checkpoint.canonicalCheckpoint(cp),
            'EQUIV|XCHECKPOINT|BTC|regtest|120|12|0||' + raw);
    });

    it('refuses supersession fields below the activation gate', function(){
        const signer = makeSigner();
        const activation = gateRegistry.get(CHECKPOINT_SUPERSEDE_KEY)['BTC:testnet'];
        const cp = checkpointAt({
            network: 'testnet', block_index: activation - 1, checkpoint_seq: 417,
            snapshot_block: activation - 1,
        });
        sign(cp, signer);
        cp.supersedes_from = activation - 2;
        cp.rules_digest = RULES_DIGEST;

        assert.throws(() => checkpoint.canonicalCheckpoint(cp), /not active/);
        assert.strictEqual(checkpoint.tryCanonicalCheckpoint(cp), null);
        const result = checkpoint.verifyCheckpoint(cp, [signer.pubkey]);
        assert.strictEqual(result.valid, false);
        assert.strictEqual(result.validSigs, 0);
    });
});

describe('Checkpoint supersession @regression', function(){

    it('fails closed when active supersession fields are malformed', function(){
        const signer = makeSigner();
        const base = sign(checkpointAt(), signer);
        const malformed = [
            { supersedes_from: 5 }, { rules_digest: RULES_DIGEST },
            { supersedes_from: -1, rules_digest: RULES_DIGEST },
            { supersedes_from: 5, rules_digest: 'zz' },
        ];
        for(const fields of malformed){
            const cp = Object.assign({}, base, fields);
            assert.strictEqual(checkpoint.tryCanonicalCheckpoint(cp), null);
            const result = checkpoint.verifyCheckpoint(cp,
                [{ pubkey: signer.pubkey, weight: '100', source: 'validator-1' }]);
            assert.strictEqual(result.valid, false);
            assert.strictEqual(result.validSigs, 0);
            assert.strictEqual(result.canonical, null);
        }
    });

    it('treats a malformed rotation step as an inconclusive wait', async function(){
        const sync = Object.assign(Object.create(ClientSync.prototype), {
            chain: 'BTC', network: 'regtest', lastAppliedBlock: 120,
            checkpointBindingMismatches: () => null,
        });
        const result = await sync.attestRotationStep(
            checkpointAt({ supersedes_from: 5 }), checkpointAt({ block_index: 120 }));
        assert.strictEqual(result.verdict, 'wait');
        assert.match(result.reason, /malformed signed form/);
    });
});

describe('Checkpoint supersession @regression', function(){

    it('follow-forward advances past a superseded step without a divergence halt', async function(){
        const seed = checkpointAt({ block_index: 90, checkpoint_seq: 9, snapshot_block: 84 });
        const superseded = checkpointAt({ block_index: 110, checkpoint_seq: 11, snapshot_block: 90 });
        const superseder = checkpointAt({
            block_index: 120, checkpoint_seq: 12, snapshot_block: 110,
            supersedes_from: 100, rules_digest: RULES_DIGEST,
        });
        const visited = [];
        const sync = syncOverRange([superseded, superseder], superseded, visited);

        const result = await sync.followCheckpointForward(superseder, seed, 'source');

        assert.strictEqual(result.verdict, 'ok');
        assert.strictEqual(result.attested, superseder);
        assert.deepStrictEqual(visited, [12], 'the superseded step must be non-binding');
    });

    it('follow-forward waits when the served checkpoint canonical is malformed', async function(){
        const seed = checkpointAt({ block_index: 90, checkpoint_seq: 9, snapshot_block: 84 });
        const attested = checkpointAt({ block_index: 120, checkpoint_seq: 12, snapshot_block: 110 });
        const served = Object.assign({}, attested, { supersedes_from: 5 });
        const sync = syncOverRange([attested], null, []);

        const result = await sync.followCheckpointForward(served, seed, 'source');

        assert.strictEqual(result.verdict, 'wait');
        assert.match(result.reason, /differs from the attested range step/);
    });
});
