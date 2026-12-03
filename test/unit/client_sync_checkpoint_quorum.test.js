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
 * ClientSync: SPV checkpoint-quorum anchor (VERIFY_CHECKPOINT_QUORUM).
 *
 * The replica fetches the source's signed checkpoint, verifies its quorum
 * against an OUT-OF-BAND pinned validator set, and asserts the checkpoint's
 * committed state_root equals the replica's OWN recomputed state_tree_roots row.
 * A single lying source cannot forge a quorum, so it cannot pass a fake state.
 * Closes the gap the recompute checks (which compare only against the same
 * source) cannot. INERT without a pinned set; never halts on transport errors.
 ********************************************************************/

const assert = require('assert');
const sinon  = require('sinon');
const crypto = require('crypto');
const axios  = require('axios');
const ClientSync   = require('../../src/client/sync');
const Utility      = require('../../src/util');
const HashVerifier = require('../../src/client/hash_verifier');
const checkpoint   = require('../../src/checkpoint');
// A fake database gains the real query methods it lacks, so a query that moved
// into a named db method still reaches the fake's doQuery exactly as before.
const { withDbMixins } = require('../helpers/db_mixins.js');

const ENVKEY = 'CHECKPOINT_VALIDATORS_BTC_REGTEST';
const MAINNET_ENVKEY = 'CHECKPOINT_VALIDATORS_BTC_MAINNET';

function makeSigner(){
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const spki = publicKey.export({ format: 'der', type: 'spki' });
    return { privateKey, pubkeyHex: spki.subarray(spki.length - 32).toString('hex') };
}
function signedCheckpoint(signer){
    const cp = {
        chain: 'BTC', network: 'regtest', block_index: 100, block_hash: 'c0'.repeat(32),
        ledger_hash: 'a1'.repeat(32), actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
        checkpoint_seq: 4, snapshot_block: 100, state_root: 'd4'.repeat(32), state_root_version: 1,
        block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1, validator_signatures: []
    };
    cp.validator_signatures = [{ pubkey: signer.pubkeyHex,
        sig: crypto.sign(null, Buffer.from(checkpoint.canonicalCheckpoint(cp), 'utf8'), signer.privateKey).toString('hex') }];
    return cp;
}
function pin(signer){
    process.env[ENVKEY] = JSON.stringify([{ pubkey: signer.pubkeyHex, weight: '100', source: signer.pubkeyHex }]);
}
function createMockDb(){
    return {
        dbName: 'test_db', dbType: 'indexer',
        getLastBlock: sinon.stub().resolves(null),
        doQuery: sinon.stub().resolves([]),
        recordHalt: sinon.stub().resolves({ block_index: 0 }),
        getActiveHalt: sinon.stub().resolves(null),
        clearHalt: sinon.stub().resolves(1)
    };
}

function createMainnetSync(signer){
    process.env[MAINNET_ENVKEY] =
        JSON.stringify([{ pubkey: signer.pubkeyHex, weight: '100', source: signer.pubkeyHex }]);
    const mainDb = createMockDb();
    const instance = new ClientSync('BTC', 'mainnet', mainDb,
        { applyBlock: sinon.stub().resolves() }, { rollback: sinon.stub().resolves() },
        new HashVerifier(),
        { SYNC_SOURCES: sync.config.SYNC_SOURCES, VERIFY_CHECKPOINT_QUORUM: true, CHECKPOINT_VERIFY_INTERVAL: 1 },
        new Utility());
    instance.lastAppliedBlock = 100;
    return { instance, mainDb };
}

function legacyCheckpoint(signer, seq){
    const cp = signedCheckpoint(signer);
    cp.network = 'mainnet';
    cp.snapshot_block = 900000;
    cp.checkpoint_seq = seq;
    cp.state_root = null;
    cp.block_merkle_root = null;
    return cp;
}

let sync, db, getStub;

function registerHooks(){
    beforeEach(function(){
        db = createMockDb();
        const applier = { applyBlock: sinon.stub().resolves() };
        const config = { SYNC_SOURCES: 'http://a:3006', VERIFY_RECOMPUTE: true,
            VERIFY_CHECKPOINT_QUORUM: true, CHECKPOINT_VERIFY_INTERVAL: 1 };
        sync = new ClientSync('BTC', 'regtest', withDbMixins(db), applier, { rollback: sinon.stub().resolves() },
            new HashVerifier(), config, new Utility());
        sync.lastAppliedBlock = 100;
        getStub = sinon.stub(axios, 'get');
        sinon.stub(console, 'log');
        sinon.stub(console, 'error');
    });
    afterEach(function(){
        sinon.restore();
        delete process.env[ENVKEY];
        delete process.env[MAINNET_ENVKEY];
    });
}

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    it('does NOT halt when the quorum verifies and the state_root matches the replica', async function(){
        const s = makeSigner(); pin(s);
        const cp = signedCheckpoint(s);
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: cp.state_root, block_merkle_root: cp.block_merkle_root }]);

        await sync.verifyCheckpointQuorum();

        assert.strictEqual(sync.isHalted(), false, 'a quorum-signed checkpoint matching local state must not halt');
        assert.ok(getStub.calledOnce, 'fetched the signed checkpoint');
        const rootReads = db.doQuery.getCalls().filter(call => call.args[0].includes('state_tree_roots'));
        assert.strictEqual(rootReads.length, 1, 'read the local state_tree_roots row once');
        assert.deepStrictEqual(rootReads[0].args[1], [100, 'BTC', 'regtest']);
    });

    it('HALTS when the checkpoint quorum is INVALID under the pinned set (rogue signer)', async function(){
        const real = makeSigner(), rogue = makeSigner(); pin(real);
        getStub.resolves({ data: signedCheckpoint(rogue) });   // signed by a key not in the pinned set

        await sync.verifyCheckpointQuorum();

        assert.strictEqual(sync.isHalted(), true);
        assert.strictEqual(sync.getHaltInfo().reason, 'checkpoint-quorum-divergence');
        assert.strictEqual(db.doQuery.called, false, 'must not even read local roots when the quorum fails');
        assert.ok(db.recordHalt.calledOnce && db.recordHalt.firstCall.args[2] === 'checkpoint-quorum-divergence');
    });

    it('HALTS when the quorum-signed state_root disagrees with the replica\'s own recompute', async function(){
        const s = makeSigner(); pin(s);
        const cp = signedCheckpoint(s);
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: 'ab'.repeat(32), block_merkle_root: cp.block_merkle_root }]);  // local differs

        await sync.verifyCheckpointQuorum();

        assert.strictEqual(sync.isHalted(), true);
        assert.strictEqual(sync.getHaltInfo().reason, 'checkpoint-quorum-divergence');
        assert.strictEqual(sync.getHaltInfo().mismatches[0].field, 'state_root');
    });
});

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    it('is INERT with no pinned set: no fetch, no halt', async function(){
        delete process.env[ENVKEY];
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(getStub.called, false, 'no out-of-band trust root => skip entirely (never fetch)');
        assert.strictEqual(sync.isHalted(), false);
    });

    it('never halts on a transport error (404 / network)', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        getStub.rejects(new Error('connect ECONNREFUSED'));
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(sync.isHalted(), false, 'a transport fault is not a divergence');
        assert.ok(warn.getCalls().some(c => /failed to fetch checkpoint/.test(c.args[0])));
        assert.strictEqual(warn.getCalls().some(c => /is not a checkpoint/.test(c.args[0])), false);
    });

    it('skips (no halt, no local read) when the replica has not reached the checkpoint height', async function(){
        const s = makeSigner(); pin(s);
        const cp = signedCheckpoint(s);
        sync.lastAppliedBlock = 50;                            // checkpoint is at 100, replica behind
        getStub.resolves({ data: cp });
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(db.doQuery.called, false, 'cannot compare a height not yet recomputed');
    });
});

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    // uuid:c9dfc3d9. Deciding "pre-commitment" from the WIRE's missing state_root alone
    // lets a rootless checkpoint served AT an active height return before the
    // seq-regression and freshness guards below without a trace. The replica
    // reads the flag-day row (checkpoint_commitment_activation, a registry row) and the verifier
    // already fail-closes on the same predicate, so the activation question is decided
    // locally. Regtest's threshold is 0, so every checkpoint here is commitment-active.
    it('WARNS on a rootless checkpoint at a commitment-ACTIVE height (does not anchor, does not halt)', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        const cp = signedCheckpoint(s);
        cp.state_root = null; cp.block_merkle_root = null;     // withheld / forged: the hub never signs this
        getStub.resolves({ data: cp });

        await sync.verifyCheckpointQuorum();

        assert.ok(warn.getCalls().some(c => /ROOTLESS checkpoint/.test(c.args[0])),
            'a rootless checkpoint past the flag-day must be surfaced, not silently dropped');
        assert.strictEqual(sync.isHalted(), false, 'absence is not proof of forgery: advisory, never a halt');
        assert.strictEqual(db.doQuery.called, false, 'must not anchor on an unverifiable checkpoint');
    });
});

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    it('skips a genuinely pre-commitment checkpoint SILENTLY (snapshot below the flag-day)', async function(){
        // mainnet's checkpoint-commitment flag-day is snapshot_block 961000; below it a
        // rootless checkpoint is the normal legacy shape and must not warn.
        const s = makeSigner();
        process.env[MAINNET_ENVKEY] =
            JSON.stringify([{ pubkey: s.pubkeyHex, weight: '100', source: s.pubkeyHex }]);
        try {
            const warn    = sinon.stub(console, 'warn');
            const mainDb  = createMockDb();
            const mainSync = new ClientSync('BTC', 'mainnet', mainDb,
                { applyBlock: sinon.stub().resolves() }, { rollback: sinon.stub().resolves() },
                new HashVerifier(),
                { SYNC_SOURCES: 'http://a:3006', VERIFY_CHECKPOINT_QUORUM: true, CHECKPOINT_VERIFY_INTERVAL: 1 },
                new Utility());
            mainSync.lastAppliedBlock = 100;

            const cp = signedCheckpoint(s);
            cp.network = 'mainnet'; cp.snapshot_block = 900000;
            cp.state_root = null; cp.block_merkle_root = null;
            getStub.resolves({ data: cp });

            await mainSync.verifyCheckpointQuorum();

            assert.strictEqual(warn.called, false,
                'below the flag-day a rootless checkpoint is normal and stays silent');
            assert.strictEqual(mainSync.isHalted(), false);
            assert.strictEqual(mainDb.doQuery.called, false);
        } finally {
            delete process.env[MAINNET_ENVKEY];
        }
    });
});

describe('ClientSync: checkpoint-quorum pre-commitment skip visibility @regression', function(){
    registerHooks();

    it('warns on object and non-object bodies that cannot identify a checkpoint', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        const bodies = [{}, '<html></html>', null, '', 0, false];
        for(const body of bodies){
            getStub.resolves({ data: body });
            await sync.verifyCheckpointQuorum();
        }
        assert.strictEqual(warn.getCalls().filter(c => /is not a checkpoint/.test(c.args[0])).length, bodies.length);
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(db.doQuery.called, false);
    });

    it('warns when a served checkpoint omits snapshot_block', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        const cp = signedCheckpoint(s);
        delete cp.snapshot_block;
        getStub.resolves({ data: cp });
        await sync.verifyCheckpointQuorum();
        assert.ok(warn.getCalls().some(c => /is not a checkpoint/.test(c.args[0])));
        assert.strictEqual(sync.isHalted(), false);
        assert.strictEqual(db.doQuery.called, false);
    });

    it('warns when a pre-commitment checkpoint follows a verified anchor', async function(){
        const s = makeSigner();
        const warn = sinon.stub(console, 'warn');
        const { instance, mainDb } = createMainnetSync(s);
        instance._lastVerifiedCheckpointSeq = 9;
        instance._lastVerifiedCheckpointBlock = 99;
        getStub.resolves({ data: legacyCheckpoint(s, 12) });
        await instance.verifyCheckpointQuorum();
        assert.ok(warn.getCalls().some(c => /PRE-COMMITMENT checkpoint/.test(c.args[0])));
        assert.strictEqual(instance.isHalted(), false);
        assert.strictEqual(mainDb.doQuery.called, false);
        assert.strictEqual(instance._lastVerifiedCheckpointSeq, 9);
    });
});

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    it('records the verified checkpoint_seq high-water mark on success', async function(){
        const s = makeSigner(); pin(s);
        const cp = signedCheckpoint(s);                       // checkpoint_seq 4
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: cp.state_root, block_merkle_root: cp.block_merkle_root }]);
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(sync._lastVerifiedCheckpointSeq, 4);
    });

    it('REJECTS a checkpoint_seq regression (source rewound / withholding) without anchoring', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        sync._lastVerifiedCheckpointSeq = 9;                  // already anchored a newer seq
        const cp = signedCheckpoint(s);                       // older: checkpoint_seq 4
        getStub.resolves({ data: cp });
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(sync.isHalted(), false, 'a regression is suspicious but not proof of forgery');
        assert.strictEqual(db.doQuery.called, false, 'must not anchor (no local root compare) on a regressed seq');
        assert.ok(warn.getCalls().some(c => /seq regression/.test(c.args[0])), 'surfaces the rewind');
        assert.strictEqual(sync._lastVerifiedCheckpointSeq, 9, 'high-water mark is not lowered');
    });

    it('fetches the anchor from CHECKPOINT_ANCHOR_URL out-of-band when configured', async function(){
        const s = makeSigner(); pin(s);
        sync.config['CHECKPOINT_ANCHOR_URL'] = 'http://hub-anchor:9000';
        const cp = signedCheckpoint(s);
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: cp.state_root, block_merkle_root: cp.block_merkle_root }]);
        await sync.verifyCheckpointQuorum();
        assert.ok(getStub.firstCall.args[0].startsWith('http://hub-anchor:9000/'),
            'fetched from the out-of-band anchor, not the audited source');
    });
});

describe('ClientSync: checkpoint-quorum anchor @regression', function(){
    registerHooks();

    it('warns (no halt) when the anchor is staler than CHECKPOINT_FRESHNESS_BLOCKS behind the tip', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        sync.config['CHECKPOINT_FRESHNESS_BLOCKS'] = 500;
        sync.lastAppliedBlock = 1000;                         // checkpoint is at 100 => 900 behind
        const cp = signedCheckpoint(s);
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: cp.state_root, block_merkle_root: cp.block_merkle_root }]);
        await sync.verifyCheckpointQuorum();
        assert.strictEqual(sync.isHalted(), false, 'staleness is advisory, never a halt');
        assert.ok(warn.getCalls().some(c => /stale anchor/.test(c.args[0])), 'alarms the freshness gap');
    });

    it('does not warn freshness when the anchor is within CHECKPOINT_FRESHNESS_BLOCKS of the tip', async function(){
        const s = makeSigner(); pin(s);
        const warn = sinon.stub(console, 'warn');
        sync.config['CHECKPOINT_FRESHNESS_BLOCKS'] = 500;
        sync.lastAppliedBlock = 100;                          // checkpoint at 100 => 0 behind
        const cp = signedCheckpoint(s);
        getStub.resolves({ data: cp });
        db.doQuery.resolves([{ state_root: cp.state_root, block_merkle_root: cp.block_merkle_root }]);
        await sync.verifyCheckpointQuorum();
        assert.ok(!warn.getCalls().some(c => /stale anchor/.test(c.args[0])));
    });
});
