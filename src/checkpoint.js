/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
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
 * XChain Sync - State Checkpoint Verifier
 *
 * Client-side verification of quorum-signed state checkpoints: the
 * light-client primitive that lets a wallet or application verify an
 * indexer/explorer's state against `2f+1` `oracle_publish` validator
 * signatures instead of trusting any single operator. Verification is
 * pure local crypto (Node built-in Ed25519): nothing here trusts the
 * server's own `verified` flag.
 *
 * Spec: xchain-documentation/protocol/actions/ANCHOR.md
 *
 ********************************************************************/

const crypto = require('crypto');
const coins  = require('./coins');
const eq     = require('./consensus/equivocation_header.js');
const swq    = require('./consensus/stake_weighted_quorum.js');
const supersede = require('./protocol/light_client/supersede_suffix.js');
// The CHECKPOINT_COMMITMENT flag day is a registry row read by its literal key (W5);
// the predicate is activeAt over the checkpoint's BTC-anchored snapshot_block.
const { activeAt } = require('./consensus/gate_registry');
const CHECKPOINT_COMMITMENT_KEY = 'checkpoint_commitment_activation.CHECKPOINT_COMMITMENT_ACTIVATION';
const CHECKPOINT_SUPERSEDE_KEY = 'checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION';
function isCheckpointCommitmentActive(snapshotBlock, network){
    return activeAt(CHECKPOINT_COMMITMENT_KEY, network, null, snapshotBlock, null);
}
function isCheckpointSupersedeActive(snapshotBlock, network){
    return activeAt(CHECKPOINT_SUPERSEDE_KEY, network, 'BTC', snapshotBlock, null);
}

// ASN.1 DER prefix for Ed25519 SPKI. Mirrors the hub's ValidatorIdentity and
// the indexer's ed25519.js, so validator signatures verify identically here.
const SPKI_ED25519_PREFIX = Buffer.from('302a300506032b6570032100', 'hex');

// The canonical signing grammar, in order:
//   1. XCHECKPOINT|CHAIN|NETWORK|BLOCK_INDEX|BLOCK_HASH|LEDGER_HASH|ACTIONS_HASH|CONTRACT_HASH|CHECKPOINT_SEQ|SNAPSHOT_BLOCK
//   2. At the commitment gate, when all four fields exist:
//      |STATE_ROOT|STATE_ROOT_VERSION|BLOCK_MERKLE_ROOT|BLOCK_MERKLE_VERSION
//   3. At the supersede gate: |SUPERSEDE|SUPERSEDES_FROM|RULES_DIGEST when both fields exist.
//   4. Legacy fold_archive appends batch metadata and an optional body digest.
//      Archive form 2 appends |XCAROOT1|MATCH_BATCH_SEQ|ROW_COUNT|MATCH_COUNT|ROW_ROOT.
//      Hub producers reject a fold archive carrying supersession fields.
//   5. At the EQUIV gate, wrap as EQUIV|XCHECKPOINT|ROUND_ID|0||RAW, where ROUND_ID is
//      CHAIN|NETWORK|BLOCK_INDEX|CHECKPOINT_SEQ plus |MATCH_BATCH_SEQ for fold_archive.
// It MUST stay byte-identical to every other producer and verifier of it: the hub's
// StateCheckpointEngine and StateAnchorPublisher, the indexer's ANCHOR verifier, recovery
// wrapper and bridge-proof checkpoint_source.js, the SDK's checkpoint.js and the explorer's
// canonicalCheckpointString.
function canonicalCheckpoint(cp){
    if (!cp) throw new Error('CheckpointVerifier: checkpoint object required');
    let raw = ['XCHECKPOINT', cp.chain, cp.network, String(cp.block_index), cp.block_hash,
            cp.ledger_hash, cp.actions_hash, cp.contract_hash,
            String(cp.checkpoint_seq), String(cp.snapshot_block)].join('|');
    // SPV Phase 2 (spec §6.1): at or above the CHECKPOINT_COMMITMENT flag-day the signed
    // string additively commits the light-client roots and version bytes, appended to the
    // RAW string BEFORE the EQUIV wrap. The all-four-present guard keeps legacy null-root
    // rows on their original rootless canonical; post-flag-day the hub never signs a
    // rootless checkpoint, so it is always true for real rows.
    if(isCheckpointCommitmentActive(cp.snapshot_block, cp.network) &&
       cp.state_root != null && cp.block_merkle_root != null &&
       cp.state_root_version != null && cp.block_merkle_version != null)
        raw += '|' + [String(cp.state_root).toLowerCase(), String(cp.state_root_version),
                      String(cp.block_merkle_root).toLowerCase(), String(cp.block_merkle_version)].join('|');
    const supersedeActive = isCheckpointSupersedeActive(cp.snapshot_block, cp.network);
    if(!supersedeActive && supersede.hasSupersedeFields(cp))
        throw new Error('checkpoint supersession fields are not active for snapshot_block ' + cp.snapshot_block);
    if(supersedeActive) raw += supersede.supersedeSuffix(cp);
    // An ANCHOR v3 wrapper section is signed over its folded archive as well (the hub's
    // foldArchiveCanonical): the batch fields follow the roots and the round id gains the seq.
    const fold = cp.fold_archive;
    if (fold != null){
        if(fold.row_root != null){
            raw += '|XCAROOT1|' + [String(fold.match_batch_seq), String(fold.row_count),
                String(fold.match_count), String(fold.row_root).toLowerCase()].join('|');
        } else {
            raw += '|' + [String(fold.match_batch_seq), String(fold.match_count),
                          String(fold.batch_crc32).toLowerCase(), String(fold.total_chunks)].join('|');
            if (fold.body_sha256 != null) raw += '|' + String(fold.body_sha256).toLowerCase();
        }
    }
    // At/above the EQUIV flag-day (gated on the BTC snapshot_block + network) the v0
    // canonical is wrapped in the uniform header (TAG=XCHECKPOINT, v0 ROUND_ID, VIEW=0);
    // below it the bare bytes (must byte-match the hub + indexer).
    if(eq.isEquivHeaderActive(cp.snapshot_block, cp.network))
        return eq.buildEquivCanonical(eq.ENGINE_TAGS.CHECKPOINT,
            cp.chain + '|' + cp.network + '|' + cp.block_index + '|' + cp.checkpoint_seq
            + (fold != null ? '|' + fold.match_batch_seq + (fold.row_root != null ? '|R' : '') : ''), 0, raw);
    return raw;
}

function tryCanonicalCheckpoint(cp){
    try { return canonicalCheckpoint(cp); }
    catch (e) { return null; }
}

// Verify one Ed25519 signature over a UTF-8 payload (never throws).
function verifySignature(payload, sigHex, pubkeyHex){
    if (!payload || !sigHex || !pubkeyHex) return false;
    if (!/^[0-9a-fA-F]{64}$/.test(pubkeyHex)) return false;
    if (!/^[0-9a-fA-F]{128}$/.test(sigHex)) return false;
    try {
        let spkiDer = Buffer.concat([SPKI_ED25519_PREFIX, Buffer.from(pubkeyHex, 'hex')]);
        let pubkeyObj = crypto.createPublicKey({ key: spkiDer, format: 'der', type: 'spki' });
        return crypto.verify(null, Buffer.from(payload, 'utf8'), pubkeyObj, Buffer.from(sigHex, 'hex'));
    } catch (e) {
        return false;
    }
}

// True when the commitment is active for this checkpoint while a required field is
// absent, which means the row cannot be verified at all: the canonical it would be
// checked against is the legacy rootless one, not what a post-flag-day producer signs.
function commitmentMissing(cp){
    if(!cp || !isCheckpointCommitmentActive(cp.snapshot_block, cp.network)) return false;
    // Treat an empty root as absent, as the hub's isRootless does; a version is absent
    // only when null or undefined, because 0 is a valid version.
    return !cp.state_root || !cp.block_merkle_root
        || cp.state_root_version === null || cp.state_root_version === undefined
        || cp.block_merkle_version === null || cp.block_merkle_version === undefined;
}

// True when the commitment is active at this checkpoint's snapshot_block. Below it the
// roots are outside the signed bytes, so a served state_root or block_merkle_root is unsigned.
function commitmentActive(cp){
    return !!cp && isCheckpointCommitmentActive(cp.snapshot_block, cp.network);
}

function supersessionDisallowed(cp){
    return supersede.hasSupersedeFields(cp)
        && !isCheckpointSupersedeActive(cp.snapshot_block, cp.network);
}

// Does one validator entry carry the stake fields the weighted regime requires?
// Blank source and a missing, blank or nonnumeric weight are all disqualifying.
// meetsStakeThreshold also fails closed on each of these (its decimal check is the
// stricter of the two), so this gate is defence in depth: keep both layers. A
// negative weight is rejected there and again here.
function isWeightedEntry(v){
    if(!v || typeof v !== 'object') return false;
    if(v.source === null || v.source === undefined || String(v.source).trim() === '') return false;
    if(v.weight === null || v.weight === undefined || String(v.weight).trim() === '') return false;
    let w = Number(v.weight);
    return Number.isFinite(w) && w >= 0;
}

function collectValidSigners(canonical, sigs, qualified){
    let seen = new Set(), validSigners = [];
    for (let s of sigs){
        let pk  = String(s && s.pubkey || '').toLowerCase();
        let sig = String(s && s.sig || '');
        if (!pk || seen.has(pk) || !qualified.has(pk)) continue;
        // Only mark a pubkey "seen" once its signature actually verifies. Marking on
        // first encounter would let a garbage-then-valid pair of entries for the same
        // qualified validator suppress the real signature (order-dependent quorum
        // under-count), which fails a legitimately-quorate checkpoint closed.
        if (verifySignature(canonical, sig, pk)){ seen.add(pk); validSigners.push(pk); }
    }
    return validSigners;
}

// Verify a checkpoint against the `oracle_publish` set qualified at its snapshot_block
// (typically the explorer verify endpoint's `validators`, or an independently fetched
// set). Each validator entry is either a bare 64-hex pubkey, in the legacy count regime,
// or { pubkey, weight, source }, required at or above the stake-weighted flag-day.
//
// Returns { valid, validSigs, quorum, weighted, canonical }. Below the flag-day `valid`
// means validSigs reached the count 2f+1; at or above it, that the VALID signers'
// distinct sources clear the source-deduped 3*sum > 2*S stake predicate. Verification is
// purely local: `weighted` is derived here from snapshot_block and network rather than
// trusting the server's `verified` flag or any supplied `is_weighted`, and only the stake
// WEIGHTS come from the supplied set, exactly as the pubkeys always have.
function verifyCheckpoint(checkpoint, validators){
    let vset      = validators || [];
    let qualified = new Set(vset.map(p => String(p && p.pubkey !== undefined ? p.pubkey : p).toLowerCase()));
    let quorum    = (qualified.size <= 1) ? 1 : Math.max(2 * Math.floor((qualified.size - 1) / 3) + 1, Math.ceil((qualified.size + 1) / 2));

    // Weighted-or-count is gated locally on the BTC-anchored snapshot_block +
    // network, byte-for-byte the same flag-day the hub/indexer flip on, and the
    // same gating the canonical signing string already applies for the equiv header.
    let weighted = swq.isStakeWeightedQuorumActive(checkpoint && checkpoint.snapshot_block, checkpoint && checkpoint.network);
    let canonical = tryCanonicalCheckpoint(checkpoint);

    // Post-activation a checkpoint MUST carry the commitment fields. canonicalCheckpoint's
    // all-four-present guard is correct there (its bytes must match the hub, indexer and
    // explorer), but it lets a ROOTLESS post-flag-day row fall back to the legacy preimage
    // so its signatures verify against that. Structural rejection therefore lives here, in
    // the verifier, where failing closed masks nothing.
    if (canonical === null || commitmentMissing(checkpoint) || supersessionDisallowed(checkpoint))
        return { valid: false, validSigs: 0, quorum: quorum, weighted: weighted, canonical: canonical };

    let sigs = checkpoint.validator_signatures;
    if (typeof sigs === 'string'){
        try { sigs = JSON.parse(sigs); } catch (e) {
            console.warn('[checkpoint] malformed validator_signatures at checkpoint_seq ' +
                          (checkpoint && checkpoint.checkpoint_seq) + '; treating as zero signatures (fail-closed):', e.message);
            sigs = [];
        }
    }
    if (!Array.isArray(sigs)) sigs = [];

    let validSigners = collectValidSigners(canonical, sigs, qualified);
    let validSigs = validSigners.length;

    let valid;
    if (weighted){
        // In the stake-weighted regime the supplied set MUST carry weight and source on
        // every entry. A legacy bare-pubkey list, or an explorer that has not been
        // upgraded, leaves stake quorum unconfirmable, so this fails closed, the
        // fail-safe direction for a light client.
        //
        // EVERY entry, not some: `.some` once let a set mix one weighted entry with
        // unweighted ones, back when meetsStakeThreshold read a missing weight as '0', and
        // one 100-weight signature cleared 3*100 > 2*100. meetsStakeThreshold now fails
        // closed on a missing weight too; this gate stays as defence in depth. The length
        // check is what fails an empty set, since `.every` is vacuously true on [].
        let hasWeights = vset.length > 0 && vset.every(v => isWeightedEntry(v));
        valid = hasWeights && swq.meetsStakeThreshold(vset, validSigners);
    } else {
        valid = qualified.size > 0 && validSigs >= quorum;
    }

    return {
        valid:     valid,
        validSigs: validSigs,
        quorum:    quorum,
        weighted:  weighted,
        canonical: canonical
    };
}

// The caller's out-of-band validator set, or null when none was supplied.
function suppliedValidators(opts){
    if (!opts || opts.validators === undefined) return null;
    if (!Array.isArray(opts.validators))
        throw new TypeError('CheckpointVerifier: opts.validators must be an array');
    return opts.validators;
}

const CHECKPOINT_COIN_PREFIX = Object.freeze({ mainnet: '', testnet: 'T', regtest: 'R' });

function checkpointCoinPlane(code){
    const upper = String(code || '').toUpperCase();
    for (const chain of coins.ALLOWED_COINS)
        for (const network of coins.NETWORKS)
            if (CHECKPOINT_COIN_PREFIX[network] + chain === upper) return { chain, network };
    return null;
}

function requestBindingMismatches(checkpoint, expected){
    const mismatches = [];
    const cp = checkpoint || {};
    if (String(cp.block_index) !== String(expected.blockIndex))
        mismatches.push({ field: 'block_index', requested: expected.blockIndex, served: cp.block_index });
    const plane = checkpointCoinPlane(expected.coin);
    if (!plane) {
        mismatches.push({ field: 'coin', requested: expected.coin, served: null });
        return mismatches;
    }
    if (String(cp.chain).toUpperCase() !== plane.chain)
        mismatches.push({ field: 'chain', requested: plane.chain, served: cp.chain });
    if (String(cp.network).toLowerCase() !== plane.network)
        mismatches.push({ field: 'network', requested: plane.network, served: cp.network });
    return mismatches.length ? mismatches : null;
}

// Judge a verify-endpoint body against the supplied set, else the served one.
// Only a supplied set anchors the verdict: the served set comes from the same
// response as the checkpoint, so it proves only that the served signers signed.
// When expected is present, the verdict is also bound to the requested coin and height.
function verifyServedCheckpoint(body, supplied, expected){
    let set = supplied !== null ? supplied : (body.validators || []);
    let result = verifyCheckpoint(body.checkpoint, set);
    const bindingMismatches = expected ? requestBindingMismatches(body.checkpoint, expected) : null;
    if (bindingMismatches) result.valid = false;
    const served = { checkpoint: body.checkpoint, snapshotAvailable: !!body.snapshot_available,
        // final and snapshotAvailable are explorer assertions, not locally verified.
        // A missing or non-true final value proves no finality and reads as false.
        final: body.final === true,
        validatorSource: supplied !== null ? 'supplied' : 'explorer' };
    if (expected) served.bindingMismatches = bindingMismatches;
    return Object.assign(served, result);
}

// Convenience: fetch a checkpoint from an explorer's verify endpoint and
// re-verify its signatures LOCALLY; the server's `verified` flag is ignored.
// Without opts.validators the set is the explorer's own, so this trusts the
// explorer for WHO the validators are; pass a set obtained out of band (or use
// the light client) for a verdict that does not.
//   explorerUrl: e.g. 'https://explorer.xchain.io'
//   coin:        explorer coin code (e.g. 'BTC', 'TBTC', 'RDOGE')
//   blockIndex:  checkpointed height
//   opts:        { validators } an out-of-band set that replaces the served one
async function fetchAndVerifyCheckpoint(explorerUrl, coin, blockIndex, fetchImpl, opts){
    let supplied = suppliedValidators(opts);
    let f = fetchImpl || (typeof fetch === 'function' ? fetch : null);
    if (!f) throw new Error('CheckpointVerifier: no fetch implementation available');
    // Trim trailing slashes without a quantified-group regex: /\/+$/ backtracks
    // polynomially on a long run of slashes, and the caller supplies this URL.
    let base = String(explorerUrl || '');
    while (base.endsWith('/')) base = base.slice(0, -1);
    let url  = base + '/' + encodeURIComponent(String(coin)) + '/api/checkpoint/' +
               encodeURIComponent(String(blockIndex)) + '/verify';
    let res  = await f(url);
    if (!res.ok) throw new Error('CheckpointVerifier: explorer returned HTTP ' + res.status);
    let body = await res.json();
    if (!body || !body.checkpoint) throw new Error('CheckpointVerifier: no checkpoint in response');
    return verifyServedCheckpoint(body, supplied, { coin, blockIndex });
}

module.exports = {
    canonicalCheckpoint,
    tryCanonicalCheckpoint,
    verifySignature,
    // Exported so callers enforce THIS predicate rather than a second copy that can
    // drift from it: here client/sync.js checkpointSkipsAnchoring, and in the SDK twin
    // protocol/light_client/validator_set_follow.js verifyCheckpointWithProvenSet.
    commitmentMissing,
    supersessionDisallowed,
    // Exported so client/sync.js gates a served root on THIS predicate, not a copy.
    commitmentActive,
    verifyCheckpoint,
    suppliedValidators,
    requestBindingMismatches,
    verifyServedCheckpoint,
    fetchAndVerifyCheckpoint
};
