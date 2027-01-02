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
 * XChain Sync - Client Sync
 *
 * Client-mode orchestrator for one chain/network/dbType triple.
 * Handles bootstrap (full snapshot), catch-up (incremental snapshot),
 * and live sync (WebSocket subscription). Manages reconnection and
 * gap detection.
 *
 * dbType is read from db.dbType. Decoder DB instances skip the
 * three-hash cross-source verification (decoder has no synthetic
 * ledger/actions/contract hashes; content is deterministic from
 * the coin node).
 *
 ********************************************************************/

const WebSocket   = require('ws');
const axios       = require('axios');
const crypto      = require('crypto');
const zlib        = require('zlib');
const fs          = require('fs');
const path        = require('path');
const validation  = require('../util/validation');
const trainActivation = require('../consensus/gates/train_gate');
const { buriedSnapshotBlock } = require('../consensus/snapshot_reorg_buffer');
const BlockHasher = require('./block_hasher');
const RollbackGuard = require('./rollback_guard');
const { decoderLinkBroken, decoderLinkState } = require('./decoder_link');
const { classDigests } = require('./state_hash_classes');
const verifiedTip = require('./verified_tip');
const haltPersistence = require('./halt_persistence');
const sourceRetry = require('./source_retry');
const catchUpAnchorGrace = require('./catch_up_anchor_grace');
const catchUpFailover = require('./catch_up_failover');
const { rollbackPreservingError } = require('./rollback_preserving_error');
const { retroactiveCapBlocks, admitRetroactiveRewind } = require('./retroactive_admission');
const replicatedTables = require('../schema/replicated_tables');
const { parseCreateTableDdl } = require('../schema/create_table_ddl');
const tableLifecycle = require('../table_lifecycle');
const stats = require('../stats/engine.js');
const { isSchemaGapError } = require('../db/tables/schema_gap');
const { SCHEMA_VERSION } = require('../schema/version');
const { activationDelayBlocks, gasTickSymbol, coinTicker, btcStakeCapabilities, VALIDATOR_QUERY_LIMIT } = require('../consensus-constants');
const { bootstrapDepthKey } = require('../config');
const checkpointVerifier = require('../checkpoint');
const supersedeFollow = require('./supersede_follow');
const M = require('../merkle');
const { getPinnedValidators, getPinnedCheckpoint, checkpointQuorumEnabled } = require('./pinned_validators');
// Resolved at each call site rather than bound once: the shim is installed by the
// entry file after this module is required, and getLogger() hands back a lazy
// façade that reaches the real sink once that has happened.
const { getLogger } = require('../observability');
const util = require('node:util');
const envConfig = require('../config');

// Tables whose row counts cannot converge between source and replica, and so are
// never a completeness signal. See the exclusion in verifyTableCounts for the
// mechanism. Declared once in replicated_tables.js, which the content-parity plan
// also reads, so the count and content checks cannot disagree about a table.
const OPERATIONAL_LOG_TABLES = new Set(replicatedTables.OPERATIONAL_LOG_TABLES);
const REISSUING_LOOKUPS = new Set(['index_addresses', 'index_tickers']);
// Stream tables a replica replaces wholesale when a count gap persists, and how many
// tries one gap gets.
const REPLICA_GAP_REPLACE_TABLES = new Set(replicatedTables.REPLACE_REPAIR_TABLES);
const REPLICA_STREAM_REPAIR_ATTEMPTS = 3;
// Synthetic holds that mean durable state could not be read, so an operator clear
// drops the in-memory flag and touches nothing in the database.
const UNREAD_STATE_HALTS = new Set([
    'halt-state-check-failed', 'rollback-guard-state-unreadable', 'startup-guard-state-unreadable'
]);
// Lock-wait timeouts on schema apply retry with exponential backoff before the
// table counts as a persistent failure.
const SCHEMA_TRANSIENT_ERRNO = 1205;  // ER_LOCK_WAIT_TIMEOUT
const SCHEMA_TRANSIENT_MAX_RETRIES = 3;
const SCHEMA_TRANSIENT_BASE_MS = 2000;
const CHECKPOINT_FETCH_FAILED = Symbol('checkpoint-fetch-failed');
const DEFAULT_SNAPSHOT_MAX_CONTENT = 536870912;
const DISPENSERS_MAX_PAGES = 1000;

function positiveSafeInteger(value, fallback){
    return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function decodedBodyLength(body){
    return Buffer.isBuffer(body) ? body.length : Buffer.byteLength(String(body));
}

function snapshotHeader(headers, name){
    let value = null;
    if(headers && typeof headers.get === 'function') value = headers.get(name);
    else if(headers) value = headers[name];
    return value === undefined || value === null || value === '' ? null : String(value);
}

function snapshotTipHeaders(headers){
    return {
        block_height: snapshotHeader(headers, 'x-block-height'),
        ledger_hash: snapshotHeader(headers, 'x-ledger-hash'),
        actions_hash: snapshotHeader(headers, 'x-actions-hash'),
        contract_hash: snapshotHeader(headers, 'x-contract-hash'),
        block_hash: snapshotHeader(headers, 'x-block-hash')
    };
}

function nextDispenserCursor(page, previousTx, previousAddr, source){
    if(page.max_tx === undefined || page.max_tx === null ||
       page.max_addr === undefined || page.max_addr === null)
        throw new Error('Dispensers paging from ' + source + ' returned no cursor');
    const tx = Number(page.max_tx);
    const addr = Number(page.max_addr);
    if(!Number.isSafeInteger(tx) || tx < 0 || !Number.isSafeInteger(addr) || addr < 0)
        throw new Error('Dispensers paging from ' + source + ' returned an invalid cursor');
    if(previousTx !== null && !(tx > previousTx || (tx === previousTx && addr > previousAddr)))
        throw new Error('Dispensers paging from ' + source + ' made no cursor progress past ' +
            previousTx + '/' + previousAddr);
    return { tx, addr };
}

function decodeSnapshotBody(body, maxBytes, source){
    if(!Buffer.isBuffer(body) || body.length < 2 || body[0] !== 0x1f || body[1] !== 0x8b)
        return body;
    const cap = Number.isSafeInteger(maxBytes) && maxBytes > 0
        ? maxBytes : DEFAULT_SNAPSHOT_MAX_CONTENT;
    try {
        return zlib.gunzipSync(body, { maxOutputLength: cap });
    } catch(e){
        if(e && (e.code === 'ERR_BUFFER_TOO_LARGE' || e instanceof RangeError)){
            const error = new Error('Refused oversized gzip snapshot body from ' + source +
                ' above ' + cap + ' bytes');
            error.code = 'ERR_SNAPSHOT_INFLATE_TOO_LARGE';
            throw error;
        }
        return body;
    }
}

function bootstrapWindowMismatch(snapshotData, base){
    if(!Number.isSafeInteger(base) || base < 0)
        return { field: 'since_block', a: 'non-negative safe integer', b: base };
    if(Object.hasOwn(snapshotData, 'since_block') &&
       (!Number.isSafeInteger(snapshotData.since_block) || snapshotData.since_block !== base))
        return { field: 'since_block', a: base, b: snapshotData.since_block };
    if(Object.hasOwn(snapshotData, 'block_height') &&
       (!Number.isSafeInteger(snapshotData.block_height) || snapshotData.block_height < base))
        return { field: 'block_height', a: 'safe integer at or above ' + base, b: snapshotData.block_height };
    return null;
}

// Permanent bootstrap exhaustion. start()-time throws already unwind to
// SyncService's sync.start().catch(... process.exit(1)) restart contract on their
// own, but the same exhaustion is also reachable MID-STREAM (the size-cap fallback
// in runIncrementalCatchUp invokes either full or height bootstrap from live WS handling),
// where the serialized WS event chain's catch would otherwise swallow it and leave
// the process alive but permanently stalled (running=true, tip never advances, no
// supervisor restart). A dedicated error type lets that catch distinguish the
// unrecoverable case (handleWsChainError) and escalate it to the same exit.
class BootstrapExhaustedError extends Error {}

// How many recent heights keep their applying block quorum on record, so a forked
// re-delivery that arrives a few blocks late is still weighed against it.
const APPLIED_QUORUM_MEMORY = 64;
const RECENT_DEEP_REORG_MEMORY = 64;

// Is the decoder `dispensers` table due a wall-clock reconcile? The one term of the
// reconcile decision that carries no cycle-counter side effect, so the recurring status
// tick can sample it without corrupting the every-Nth catch-up cadence. Measured from the
// later of the last success and `since` (the tick's last attempt, else when live-follow
// began), so a snapshot-bootstrapped replica that never reconciled is still bounded and a
// failing re-dump retries once per interval, not once per tick. No time known: not due.
function dispenserIntervalDue(config, lastReconcileAt, nowMs, since){
    let maxIntervalMs = parseInt(config['DISPENSERS_RECONCILE_MAX_INTERVAL_MS'], 10);
    if(isNaN(maxIntervalMs) || maxIntervalMs < 0) maxIntervalMs = 1800000;
    if(maxIntervalMs === 0) return false;            // explicitly disabled
    let from = latestTime(lastReconcileAt, since);
    if(from == null) return false;
    return (nowMs - from) >= maxIntervalMs;
}

// Return the later of two optional epoch-ms times, or null when neither is set.
function latestTime(a, b){
    if(a == null) return (b == null) ? null : b;
    if(b == null) return a;
    return Math.max(a, b);
}

function dispenserReorgRetryDue(client, nowMs){
    return client._dispenserReorgRetryAt != null && client._dispenserReorgRetryAt <= nowMs;
}

function blockHashFields(row){
    return {
        ledger_hash: row.ledger_hash,
        actions_hash: row.actions_hash,
        contract_hash: row.contract_hash,
        state_hash: row.state_hash
    };
}

// Compare hashes only at equal heights so tip skew cannot masquerade as divergence.
function compareSourceBlockHashes(client, source, blockHeight, remoteStatus, localHashes){
    if(remoteStatus.block_height != null && Number(remoteStatus.block_height) !== blockHeight){
        getLogger().warn('Skipping cross-source hash check: tip skew (local height ' + blockHeight +
            ', source ' + source + ' height ' + remoteStatus.block_height + ')');
        return { verdict: 'skew', mismatches: null };
    }
    const unresolvedLocalFields = ['ledger_hash', 'actions_hash', 'contract_hash']
        .filter(field => localHashes[field] == null);
    if(unresolvedLocalFields.length){
        getLogger().warn('Skipping cross-source hash check: unresolved local hash lookup at block ' +
            blockHeight + ' for ' + unresolvedLocalFields.join(', ') +
            ' (possible index_transactions gap), not divergence against ' + source);
        return { verdict: 'unresolved', mismatches: null };
    }
    const missingRemoteHash = ['ledger_hash', 'actions_hash', 'contract_hash']
        .some(field => localHashes[field] != null && remoteStatus[field] == null);
    if(remoteStatus.hash_identity_consistent === false || missingRemoteHash){
        getLogger().warn('Skipping cross-source hash check: source ' + source +
            ' has no consistent hash identity at block ' + blockHeight);
        return { verdict: 'skew', mismatches: null };
    }
    let result = client.hashVerifier.compareBlockHashes(blockHeight,
        blockHashFields(localHashes), blockHashFields(remoteStatus));
    // Log a one-sided state_hash as a skip; it never changes the verdict.
    for(let skip of (result.skipped || [])){
        getLogger().warn(skip.field + ' not compared against ' + source + ' at block ' + blockHeight + ': ' + skip.reason);
    }
    if(result.match){
        getLogger().info('Hash verification passed against ' + source);
        return { verdict: 'agree', mismatches: null };
    }
    getLogger().error('HASH MISMATCH at block ' + blockHeight + ' against ' + source);
    getLogger().error(util.format('Mismatches:', JSON.stringify(result.mismatches)));
    return { verdict: 'diverge', mismatches: result.mismatches };
}

// Report completeness gaps without changing the hash verdict or halting the replica.
// The decoder count check's verdict. The periodic sweep (`periodic`) logs a shortfall
// at warn, as ClientSync.reportCompletenessShortfalls does: one sweep's lag heals by
// itself, and a persistent gap escalates through REPLICA_GAP_PERSISTENT. A one-shot
// verify keeps the error line.
function reportDecoderCountResults(source, blockHeight, remoteStatus, countMismatches, periodic, unread){
    if(countMismatches.length){
        let log = periodic ? getLogger().warn.bind(getLogger()) : getLogger().error.bind(getLogger());
        log('TABLE_COUNT_MISMATCH at block ' + blockHeight + ' against ' + source +
            '; decoder snapshot may be truncated or incomplete:');
        log(JSON.stringify(countMismatches));
    } else if(remoteStatus.table_counts && !(unread && unread.size)){
        getLogger().info('Table-count verification passed against ' + source);
    }
}

function reportTableCountResults(source, blockHeight, remoteStatus, countMismatches, unread){
    let shortfalls = countMismatches.filter(m => m.reason !== 'replica-ahead');
    let ahead = countMismatches.filter(m => m.reason === 'replica-ahead');
    if(shortfalls.length){
        getLogger().error('TABLE_COUNT_MISMATCH at block ' + blockHeight + ' against ' + source +
            '; follower may be missing replicated rows:');
        getLogger().error(JSON.stringify(shortfalls));
    }
    if(ahead.length){
        getLogger().error('TABLE_COUNT_REPLICA_AHEAD at block ' + blockHeight + ' against ' + source +
            '; follower holds rows the source deleted (un-replicated forward DELETE?):');
        getLogger().error(JSON.stringify(ahead));
    }
    if(!countMismatches.length && remoteStatus.table_counts && !(unread && unread.size)){
        getLogger().info('Table-count verification passed against ' + source);
    }
}

// Check map content only when both peers expose comparable same-height data.
function shouldCompareIndexMap(client, blockHeight, remoteStatus, countMismatches){
    return client.config['INDEX_MAP_PARITY_CHECK']
        && remoteStatus.index_map_checksum != null
        && Number(remoteStatus.block_height) === blockHeight
        && !countMismatches.some(m => m.table === 'index_addresses');
}

// Report advisory map divergence and tell the caller whether to record it.
function reportIndexMapResult(client, source, blockHeight, localChecksum, remoteChecksum){
    let result = client.hashVerifier.compareIndexMap(blockHeight, localChecksum, remoteChecksum);
    if(result.match){
        getLogger().info('Index-map parity passed against ' + source);
        return false;
    }
    getLogger().warn('INDEX_MAP_PARITY mismatch at block ' + blockHeight + ' against ' + source +
        ': local=' + localChecksum + ' source=' + remoteChecksum +
        ' (advisory, NOT halting; id->address map content diverged at equal row count)');
    return true;
}

function buildDivergenceHalt(blockIndex, mismatches, sources, reason){
    return {
        blockIndex, reason: reason || 'cross-source-divergence',
        mismatches: mismatches || [], sources: sources || [],
        at: new Date().toISOString()
    };
}

// Read a served checkpoint_seq as the integer the federation signed, or null when none can be.
// canonicalCheckpoint signs String(seq), so 417, "417" and [417] carry the same signature
// and must compare the same; a seq that is not a plain decimal can never carry a genuine one.
function signedCheckpointSeq(value){
    let text;
    try { text = String(value); } catch(e){ return null; }
    if(!/^(0|[1-9][0-9]*)$/.test(text)) return null;
    let seq = Number(text);
    return Number.isSafeInteger(seq) ? seq : null;
}

// Log the operator banner for a checkpoint-anchor halt reason; false for any other reason.
function logCheckpointHaltReason(reason, blockIndex){
    if(reason === 'checkpoint-quorum-divergence'){
        getLogger().error('block ' + blockIndex + ': the federation quorum-signed checkpoint does not');
        getLogger().error('match this replica (quorum failed under the pinned validator set, or its');
        getLogger().error('committed state_root disagrees with the replica\'s own recompute). The');
        getLogger().error('source served state the federation did not sign. HALTING (applying no');
        getLogger().error('further blocks). Operator must investigate and clear before resuming.');
    } else if(reason === 'checkpoint-freshness-stale'){
        getLogger().error('block ' + blockIndex + ': the newest federation quorum checkpoint trails the');
        getLogger().error('replica tip by more than CHECKPOINT_FRESHNESS_BLOCKS and CHECKPOINT_FRESHNESS_STRICT');
        getLogger().error('is on. The tail past the last anchor is unverifiable against the federation, so');
        getLogger().error('this replica refuses to serve it. HALTING (applying no further blocks). Operator');
        getLogger().error('must restore a fresh anchor (or clear strict mode) and clear before resuming.');
        getLogger().error('The anchor source may be withholding anchorable checkpoints or be unreachable.');
    } else if(reason === 'checkpoint-binding-mismatch'){
        getLogger().error('block ' + blockIndex + ': the anchor source served a federation checkpoint for a');
        getLogger().error('different chain or network than this replica, so its roots cannot be compared');
        getLogger().error('here. This replica\'s own state is not implicated. HALTING (applying no further');
        getLogger().error('blocks). Operator must fix CHECKPOINT_ANCHOR_URL (or the first sync source) and');
        getLogger().error('its routing, then clear before resuming.');
    } else {
        return false;
    }
    return true;
}

function logDivergenceReason(client, blockIndex, mismatches){
    if(client._halted.reason === 'local-recompute-divergence'){
        getLogger().error('block ' + blockIndex + ': local recompute diverged from committed hash. Replica');
        getLogger().error('integrity failure. HALTING (applying no further blocks). Operator must');
        getLogger().error('investigate replica state and clear before this validator can resume.');
    } else if(client._halted.reason === 'recompute-error'){
        getLogger().error('block ' + blockIndex + ': the bulk-range block recompute ERRORED after');
        getLogger().error('retries. This recompute is the only verification of the applied range');
        getLogger().error('(at the catch-up join it is what catches a reorg that crossed a');
        getLogger().error('disconnect), so the replica cannot prove its state. HALTING (applying');
        getLogger().error('no further blocks). Operator must fix the local fault (DB, schema) and');
        getLogger().error('clear before this validator can resume.');
    } else if(client._halted.reason === 'boundary-read-error'){
        getLogger().error('block ' + blockIndex + ': the committed block hash could not be READ after');
        getLogger().error('retries, so the bulk-range verification could not run at all. An unreadable');
        getLogger().error('hash is not an absent one: treating it as absent would skip the only check');
        getLogger().error('the applied range gets. HALTING (applying no further blocks). Operator must');
        getLogger().error('fix the local database fault and clear before this validator can resume.');
    } else if(client._halted.reason === 'max-rollback-depth-exceeded'){
        getLogger().error('block ' + blockIndex + ': reorg too deep to roll back safely (exceeds');
        getLogger().error('MAX_ROLLBACK_DEPTH). The replica is stranded on the orphaned fork and');
        getLogger().error('cannot rewind to the new canonical base. HALTING (applying no further');
        getLogger().error('blocks). Operator must investigate, resnapshot/rewind, and clear before');
        getLogger().error('this validator can resume.');
    } else if(client._halted.reason === 'rewind-below-bootstrap-floor'){
        getLogger().error('block ' + blockIndex + ': the rewind target is at or below this replica\'s');
        getLogger().error('truncation floor, where no local history exists. HALTING before any rows');
        getLogger().error('change. Operator must resnapshot the truncated replica, then clear the halt.');
    } else if(client._halted.reason === 'no-source-quorum'){
        getLogger().error('block ' + blockIndex + ': the active sources split with NO majority reaching');
        getLogger().error('SOURCE_QUORUM (' + client.effectiveQuorum() + ' of ' + client.activeSourceCount() +
            ' active). The replica cannot determine which chain is canonical, so it must not');
        getLogger().error('pick one. HALTING (applying no further blocks). Operator must investigate');
        getLogger().error('the contending sources and clear before this validator can resume.');
    } else if(logCheckpointHaltReason(client._halted.reason, blockIndex)){
        return;
    } else if(client._halted.reason === 'train-activation'){
        let m = (mismatches && mismatches[0]) || {};
        getLogger().error('block ' + blockIndex + ': TRAIN ACTIVATION HALT. The signed release manifest requires');
        getLogger().error('rule set ' + m.required + ' from BTC height ' + m.at_height + ' on ' + m.network +
            ', which this build does');
        getLogger().error('not implement. Applying this block under the old rules would fork. HALTING');
        getLogger().error('(applying no further blocks). REQUIRED OPERATOR ACTION: update this node to the');
        getLogger().error('platform version that carries the rule set, then clear. Clearing without the');
        getLogger().error('update is not a supported path.');
        if(m.reason) getLogger().error(m.reason);
    } else {
        getLogger().error('block ' + blockIndex + ': sources disagree on the consensus hash. One is on a');
        getLogger().error('forked/Byzantine chain. HALTING (applying no further blocks). Operator must');
        getLogger().error('investigate and clear before this validator can resume.');
    }
}

function logDivergenceHalt(client, blockIndex, mismatches, sources){
    getLogger().error('================================================================');
    getLogger().error('CONSENSUS DIVERGENCE HALT: ' + client.chain + '/' + client.network + '/' + client.dbType);
    logDivergenceReason(client, blockIndex, mismatches);
    getLogger().error('mismatches: ' + JSON.stringify(mismatches));
    getLogger().error('sources: ' + JSON.stringify(sources));
    getLogger().error('================================================================');
}

function stopDivergenceApply(client){
    // Stop the live apply path; pending cross-source hashes are now moot.
    client.pendingHashes.clear();
    client._strictConfirmPending.clear();
    for(let [, timer] of client._applyTimers) clearTimeout(timer);
    client._applyTimers.clear();
    client.clearAllPendingReorgs();
}

// Keep the highest numeric height a server reported; null until one arrives.
function updateLastKnownServerBlock(client, blockIndex){
    if(typeof blockIndex === 'number' &&
       (client.lastKnownServerBlock === null || blockIndex > client.lastKnownServerBlock)){
        client.lastKnownServerBlock = blockIndex;
    }
}

// Recover any reported height above the applied tip, including one failed live apply.
// A block awaiting live quorum owns its height until that path releases or rejects it.
function statusGapStart(client, blockHeight){
    if(client.lastAppliedBlock === null || !(blockHeight > client.lastAppliedBlock))
        return null;
    if(client.pendingHashes.has(client.lastAppliedBlock + 1))
        return null;
    client.logGap('Block gap detected: local=' + client.lastAppliedBlock + ' remote=' + blockHeight);
    return client.lastAppliedBlock + 1;
}

// Decoder-only status-tick reconcile gate; needs an applied block and no reconcile in flight.
// A rollback makes it due at once; a failed attempt becomes due after its own backoff,
// even when the periodic interval is disabled.
function shouldReconcileDispensersOnStatus(client){
    return client.dbType === 'decoder' && !client._halted && client.lastAppliedBlock !== null &&
        !client._dispenserReconcileInFlight &&
        (client._dispenserReconcileAfterReorg === true || client._dispenserReconcilePending === true ||
         dispenserReorgRetryDue(client, Date.now()) ||
         client.dispenserReconcileIntervalDue(Date.now()));
}

function warnTruncatedRetroactiveWindow(client){
    if(client._truncatedDepth < 1) return;
    let capBlocks;
    try {
        capBlocks = retroactiveCapBlocks(client.coinTicker,
            client.config['RETROACTIVE_REWIND_CAP_HOURS'] || 72);
    } catch(e){ return; }
    if(client._truncatedDepth > capBlocks) return;
    getLogger().warn('SYNC_BOOTSTRAP_DEPTH for ' + client.chain + '/' + client.network +
        ' is ' + client._truncatedDepth + ', within the quorum-backed retroactive rewind cap of ' +
        capBlocks + ' blocks. A rewind at or below the held floor will HALT with reason ' +
        'rewind-below-bootstrap-floor. Set the bootstrap depth above ' + capBlocks +
        ' to keep every admitted rewind inside the held window.');
}

class ClientSync {

    constructor(chain, network, db, applier, rollback, hashVerifier, config, util) {
        this.chain        = chain;
        // Canonical TICKER form of `chain`, for consensus / activation lookups keyed
        // '<TICKER>:<network>' (see coinTicker). `this.chain` keeps the caller's form
        // because the transport routes legitimately use the full name
        // (/snapshot/indexer/dogecoin/testnet); only the consensus lookups need this.
        this.coinTicker   = coinTicker(chain);
        this.network      = network;
        this.db           = db;
        this.dbType       = (db && db.dbType) ? db.dbType : 'indexer';
        this.applier      = applier;
        this.rollback     = rollback;
        this.hashVerifier = hashVerifier;
        this.config       = config;
        this.util         = util;
        this.maxRollbackDepth = envConfig.resolveMaxRollbackDepth(
            this.chain, this.network, this.config['MAX_ROLLBACK_DEPTH'],
            this.config['MAX_ROLLBACK_DEPTH_EXPLICIT']);
        this.rollbackGuard = new RollbackGuard(this.maxRollbackDepth);
        // Independent block-hash recomputation (true byzantine / replication-
        // integrity detection). Verifies the replicated raw rows actually hash to
        // the committed hash, rather than trusting verbatim-replicated hashes.
        this.blockHasher  = new BlockHasher(db, util);

        // VERIFY_RECOMPUTE=false is DECLARED UNSAFE for consensus-relevant
        // replicas (operator decision 2026-06-12): the recompute is the only
        // verification of the catch-up JOIN block, so without it a reorg that
        // crosses a disconnect/restart silently forks this replica onto the new
        // chain while it keeps the orphaned blocks. Warn loudly at construction
        // so the operator sees it once per client session, on every entry path.
        if(this.dbType === 'indexer' && this.config['VERIFY_RECOMPUTE'] === false){
            getLogger().error('================================================================');
            getLogger().error('WARNING: VERIFY_RECOMPUTE is DISABLED for ' + this.chain + '/' +
                this.network + '/indexer. This mode is UNSAFE for consensus-relevant');
            getLogger().error('replicas: a reorg occurring while this client is disconnected or');
            getLogger().error('restarting will be stitched onto the orphaned tip UNVERIFIED and');
            getLogger().error('the replica will silently follow the forked chain. Use only for');
            getLogger().error('throwaway read-only mirrors whose state nothing downstream trusts.');
            getLogger().error('================================================================');
        }

        // Per-chain subscribe mode: 'full' (default) or 'infra-only' (SYNC_MODE_<CHAIN>,
        // e.g. SYNC_MODE_DOGE=infra-only). Resolved ONCE here: the server filters an
        // infra-only subscriber's live blocks down to ServerPoller.infraTables (stakes,
        // delegations, validator_rewards, prices, reward_claims, index tables, actions,
        // repair journals, and blocks/sync_meta tip markers), so the replica is
        // deliberately incomplete and the apply-time VERIFY_* gates, which
        // recompute consensus hashes / the state_hash / the SMT roots over the replica's
        // rows, cannot pass: the first filtered block would trip a DURABLE
        // local-recompute-divergence halt mislabelling a configured mode as corruption.
        // Refuse to start in that combination and name the remedy, rather than silently
        // weakening gates the repo declares UNSAFE to turn off (operator decision
        // 2026-06-12): the all-gates-off posture stays an explicit operator choice.
        let modeKey    = 'SYNC_MODE_' + String(this.chain).toUpperCase();
        this._syncMode = envConfig.envValueByName(modeKey) || this.config[modeKey] || 'full';
        if(this.dbType === 'indexer' && this._syncMode === 'infra-only'){
            let haltingGates = [];
            if(this.config['VERIFY_RECOMPUTE'])                  haltingGates.push('VERIFY_RECOMPUTE');
            if(this.config['VERIFY_STATE_HASH'] !== false)       haltingGates.push('VERIFY_STATE_HASH');
            if(this.config['VERIFY_STATE_COMMITMENT'] !== false) haltingGates.push('VERIFY_STATE_COMMITMENT');
            if(haltingGates.length){
                throw new Error(modeKey + '=infra-only on ' + this.chain + '/' + this.network + '/indexer ' +
                    'cannot run with halting verification enabled (' + haltingGates.join(', ') + '): the ' +
                    'source filters infra-only live blocks to the infrastructure tables, so the apply-time ' +
                    'recompute over the withheld rows would durably halt the replica on its first filtered ' +
                    'block. Either unset ' + modeKey + ' (full replica) or, for a throwaway infra mirror whose ' +
                    'state nothing downstream trusts, set ' + haltingGates.map(g => g + '=false').join(' ') +
                    ' explicitly (DECLARED UNSAFE for consensus-relevant replicas).');
            }
        }

        this.sources    = this.config['SYNC_SOURCES'].split(',').map(s => s.trim()).filter(s => s);
        this._preferredSourceIndex = null;
        this.running    = false;
        this.wsConns    = [];
        this._reconnectTimers = new Map();
        this._streamWatchdogs = new Map();
        this._sourceLastWsEventAt = new Map();
        this._sourceLastReportedTip = new Map();
        this._wsPendingEventCount = new Map();
        this._wsPendingBytes = new Map();
        this._sourcesNeedingRecovery = new Set();
        this._provenWsSources = new Set();
        this.lastAppliedBlock     = null;
        this.lastHashes           = null;
        this.lastKnownServerBlock = null;
        this._catchUpInFlight     = null;
        this._catchUpPending      = false;
        this._catchUpTipMoved     = false;
        this._liveFollowCatchUpTimer = null;

        // Wall-clock of the last WebSocket event received from ANY source. Drives the
        // source_height_stale signal on /status: lastKnownServerBlock only advances on
        // live events, so after a silent WS drop it freezes and lag_blocks reads 0 once
        // the replica catches up to it. A stale timestamp surfaces that the live signal
        // has gone quiet even though lag still computes to 0. null = no event seen yet
        // (staleness reported as unknown, not stale, during initial bootstrap).
        this._lastWsEventAt = null;

        // Highest checkpoint_seq the SPV anchor has successfully verified. The anchor
        // rejects a fetched checkpoint whose seq regresses below this: a genuine
        // federation sequence only advances, so a lower seq means the source rewound
        // (withholding the newer checkpoints that would catch a forged tail). null until
        // the first checkpoint is anchored. INERT unless VERIFY_CHECKPOINT_QUORUM is on.
        // Newest verified checkpoint block. Restored from sync_state at startup so a restart
        // cannot erase the strict-freshness base. null until the first anchor.
        this._lastVerifiedCheckpointSeq = this._lastVerifiedCheckpointBlock = null;
        // Tip where the one-shot rootless catch-up grace began; undefined until read.
        this._catchUpAnchorMark = undefined;

        // Truncated-replica join block. Set by bootstrapFromHeight when this chain
        // is seeded from a recent height (SYNC_BOOTSTRAP_DEPTH_*) rather than full
        // history. The join block has no in-replica predecessor, so its chained
        // previous_hash cannot be recomputed; verifyRecompute skips ONLY this block.
        // null = full-history replica (every block is independently recomputed).
        this._bootstrapBase = null;

        // Truncated-mode depth (blocks) for THIS chain, from
        // SYNC_BOOTSTRAP_DEPTH_<CHAIN>_<NETWORK>. >= 1 means this is a fast/large
        // chain seeded from a recent height: both bootstrap AND catch-up sync the
        // append-only lookup tables out of band via the id-cursor paged route
        // (a single full-dump of e.g. index_transactions exceeds the content limit).
        // 0 = full-history replica (unchanged bundled-snapshot path). Read from
        // config (always available), NOT from _bootstrapBase, so it governs catch-up
        // correctly after a restart (when the replica is non-empty and _bootstrapBase
        // is null). Applies to BOTH dbTypes of the chain: the indexer recompute/join
        // handling is indexer-specific, but the decoder (no synthetic chain hash, just
        // block_hash continuity) seeds the same way and its 2.4M-row index_transactions
        // is the same content-limit wall, so a depth-configured chain truncates both.
        // Keyed through bootstrapDepthKey, NOT by `this.chain` directly: the hub hands
        // this constructor the full lowercase name ('dogecoin') while the env key names
        // the chain however the operator spelled it, so both sides must fold onto the
        // ticker or the lookup misses and falls through to 0, the full-snapshot branch.
        let _depthMap = this.config['SYNC_BOOTSTRAP_DEPTH'] || {};
        this._truncatedDepth = _depthMap[bootstrapDepthKey(this.chain, this.network)] || 0;

        // Guard: a truncation depth must exceed MAX_ROLLBACK_DEPTH. The join floor
        // `base = tip - depth` is the deepest block the replica holds; a reorg that
        // rewinds further than `depth` blocks would need to roll back BELOW the floor,
        // which the replica cannot do (no pre-base history). MAX_ROLLBACK_DEPTH (default
        // per chain, see config.resolveMaxRollbackDepth) is the deepest ordinary
        // reorg the client will roll back, so a depth <= MAX_ROLLBACK_DEPTH lets an
        // in-window reorg request a rollback past the floor.
        // Clamp the effective depth up to MAX_ROLLBACK_DEPTH + 1 and warn loudly so a
        // misconfigured small depth can't quietly strand the replica. (depth 0 = full-
        // history replica, not truncated, so it is exempt.)
        if(this._truncatedDepth >= 1){
            let maxRollback = Number(this.maxRollbackDepth);
            if(!Number.isFinite(maxRollback) || maxRollback < 1) maxRollback = 100;
            if(this._truncatedDepth <= maxRollback){
                let clamped = maxRollback + 1;
                getLogger().warn('SYNC_BOOTSTRAP_DEPTH for ' + this.chain + '/' + this.network +
                    ' is ' + this._truncatedDepth + ', which is <= MAX_ROLLBACK_DEPTH (' + maxRollback +
                    '). A reorg within the rollback window could request a rollback below the truncation ' +
                    'floor, which a truncated replica cannot perform. Clamping bootstrap depth up to ' +
                    clamped + ' so the held window always exceeds the max rollback depth.');
                this._truncatedDepth = clamped;
            }
        }
        warnTruncatedRetroactiveWindow(this);

        // Pending blocks from secondary sources for cross-verification
        this.pendingHashes = new Map(); // blockHeight -> { sourceIndex: hashes }

        // Per-block fallback timers for cross-source confirmation. Keyed by blockIndex;
        // armed once (regardless of which source arrives first) so a non-primary source
        // that delivers first still triggers the timeout if the other source never arrives.
        this._applyTimers = new Map();
        this._reorgGeneration = 0;

        // Blocks that timed out cross-source confirmation while HASH_CONFIRM_STRICT
        // is on. Strict mode refuses to apply a block that only one source confirmed;
        // rejecting it at the live path alone is not enough, because the very next
        // status/gap trigger would re-fetch and apply the block single-source via the
        // incremental catch-up path, silently defeating the strict gate. A height
        // recorded here blocks single-source catch-up until the block is confirmed by
        // a second source over the live stream (which clears it) or an operator
        // intervenes. INERT unless HASH_CONFIRM_STRICT is on with 2+ sources.
        this._strictConfirmPending = new Set();

        // Source-reported reorgs held for cross-source agreement, keyed by the reported
        // height: { votes: Set of sourceIndex, timer, event, rewind }. The delete side
        // follows the same quorum, timeout and strict rule as block application.
        this._pendingReorgs = new Map();
        this._recentDeepReorgs = new Map();

        // Heights of source reorgs refused for lack of quorum under HASH_CONFIRM_STRICT.
        // The refused source's next block would otherwise land single-source through the
        // catch-up refill, so a height recorded here blocks catch-up until a quorum
        // reports it (which clears it) or the held report is dropped.
        this._strictReorgPending = new Set();

        // Multi-source Byzantine quorum.
        // Effective agreement threshold over the configured source set. SOURCE_QUORUM=0
        // (unset) selects the simple-majority default ceil((N+1)/2): N=1 -> 1 (single-
        // source posture), N=2 -> 2 (a 1-1 split has no majority and halts, exactly as
        // the prior pairwise path), N=3 -> 2, N=4 -> 3 (=2f+1, tolerates f=1 Byzantine of
        // 3f+1). An explicit value is clamped to [1, N]. Below-majority values let f
        // colluding sources out-vote the honest set: an operator's deliberate choice.
        let _numSources = this.sources.length;
        let _rawQuorum = Number(this.config['SOURCE_QUORUM'] || 0);
        if(_rawQuorum >= 1){
            this.sourceQuorum = Math.min(Math.max(1, _rawQuorum), Math.max(1, _numSources));
        } else {
            this.sourceQuorum = _numSources >= 1 ? Math.ceil((_numSources + 1) / 2) : 1;
        }

        // Byzantine-source strike accounting. Per source index, the recent block indices
        // at which that source dissented from the applied quorum majority. Pruned to a
        // sliding window (SOURCE_STRIKE_WINDOW blocks); a source whose live strike count
        // reaches SOURCE_EVICT_THRESHOLD is evicted from the active quorum denominator.
        this._sourceStrikes = new Map();    // sourceIndex -> [blockIndex, ...]
        this._evictedSources = new Set();   // sourceIndex
        this._sourceEvictThreshold = Math.max(1, Number(this.config['SOURCE_EVICT_THRESHOLD'] || 3));
        this._sourceStrikeWindow   = Math.max(1, Number(this.config['SOURCE_STRIKE_WINDOW'] || 200));

        // The block quorums that applied recent heights: per height, the agreed row and the
        // agreeing sources. acceptBlockQuorum drops the tally, so without this a forked
        // re-delivery that arrives after the apply reads as an uncontested lone report
        // (see refuteLateDissent). An entry counts only while that height's committed row
        // still equals the agreed one; heights older than APPLIED_QUORUM_MEMORY are dropped.
        this._appliedQuorums = new Map();   // blockIndex -> { members: [sourceIndex...], row }

        // Count of sources that agreed on the most recently applied block (for /status).
        this._lastSourcesAgreeing = null;

        // Upstream replication evidence, per CONNECTED source index. A server's status
        // event carries its own DB tip (source_block_height) and the verdict its
        // ServerPoller reached on its own database (replica_stale, replica_seconds_behind).
        // Discarding it left this follower publishing lag_blocks 0 against a server whose
        // SQL replica had stopped applying hours earlier: both of that server's heights
        // freeze together, so we catch up to the frozen tip while the heartbeats keep
        // source_height_stale false. Rewritten on EVERY status event, not only when the
        // height advances, because a stalled upstream is exactly the case where it never
        // advances again; dropped when the socket closes, so a disconnected source's last
        // verdict is never mistaken for current evidence.
        this._upstreamStatus = new Map();   // sourceIndex -> { sourceHeight, stale, secondsBehind }

        // Applied-block heartbeat state. After committing each live block we report
        // our applied height back to the source servers so operators can observe
        // this validator's lag via the server's /status endpoint. Debounced to avoid
        // a round-trip per block under fast sync: flush every 10 blocks, or after 5s,
        // whichever comes first.
        this._hbLastSentBlock   = null;
        this._hbTimer           = null;
        this.lastAppliedBlockTime = null;

        // Stable identifier for this validator, used in POST /validator-heartbeat.
        // Operators set VALIDATOR_ID explicitly; we fall back to the system hostname.
        this.validatorId = envConfig.validatorIdFromEnv() || require('os').hostname() || 'unknown';

        // Divergence halt. Set (in-memory + durably in sync_halt) when a confirmed
        // cross-source consensus-hash divergence is detected. Once halted the client
        // applies NO further blocks and stays halted across restarts until an
        // operator clears it. null = healthy.
        this._halted = null; // { blockIndex, reason, mismatches, sources, at }

        // Platform-train activation verdict for the block (or snapshot tip) this
        // follower is about to apply (src/consensus/gates/train_gate.js), or null before the
        // first evaluation. `pending` means the signed release manifest names a rule
        // set this build does not implement and the boundary is still ahead, which
        // /status carries so the halt is announced before it fires; `halt` means the
        // boundary is reached and the follower recorded a durable train-activation
        // halt through the same sync_halt path as a divergence. The log tick keeps
        // the periodic pending/halt reminder from firing on every apply.
        this.trainActivation          = null;
        this._trainActivationLogTick  = 0;
        // The manifest's trainActivation block, resolved once and cached: undefined
        // until the first resolution, null when the manifest carries none (every MINOR
        // and PATCH train). A resolution fault is not cached so a manifest that becomes
        // readable later is picked up on the next apply.
        this._trainActivationRequired = undefined;

        // SMT roots computed for a block that is COMMITTED but not yet past the
        // post-commit verification gates, carried so a retry of that height still runs
        // the commitment comparison (see applyBlockEvent). null = nothing outstanding.
        this._unverifiedRoots = null; // { blockIndex, roots }

        // Highest block whose rows reproduced its committed hashes (see verified_tip.js):
        // undefined until read from sync_state, null when no marker is stored.
        this._verifiedTip = undefined;
        this._tailVerify = null;          // the shared walk over blocks above the marker
        this._stopping = false;           // stop() requested; long walks end between windows
        this._startupWork = null;         // finite startup work the shutdown drain waits for
        this.armStopSignal();
        this._inFlightWork = new Set();   // live applies the shutdown drain waits for
        this._haltDurable = true;         // false while a halt's sync_halt write is pending
        this._haltPersistTimer = null;

        // Throttle stamp for the periodic replica-completeness sweep against the
        // active source that sent the status tick (see maybeVerifyCompleteness). 0 = never swept, so the
        // first equal-height status tick of a process runs one baseline sweep.
        this._lastCompletenessSweepAt = 0;

        // Persistent replica-gap state (see trackReplicaGaps). Keyed by table name,
        // one entry per table this replica has been found short of the source at
        // EQUAL heights, carrying how long and across how many sweeps the shortfall
        // has survived. A shortfall seen on one sweep can still be a race (the local
        // count and the source's /status read are seconds apart); a shortfall that
        // survives consecutive equal-height sweeps is replicated rows this follower
        // will never receive on its own, which is what this state exists to escalate.
        this._replicaGaps = new Map();
        // Whether a non-empty gap set has been written to sync state, so the keys get
        // cleared exactly once on convergence instead of rewritten every sweep (and
        // so a stale "short N rows" value cannot outlive the gap it described).
        this._replicaGapRecorded = false;
        // Sweeps a table must stay short before the loud alert fires, and how often
        // that alert may repeat afterwards. Defaults: escalate on the second
        // consecutive sweep, then at most every 6 h. A gap that GROWS re-alerts
        // immediately regardless of the repeat window, because a widening gap is a
        // new fault rather than the known one.
        this._replicaGapAlertSweeps   = this.numericSetting('REPLICA_GAP_ALERT_SWEEPS', 2, 1);
        this._replicaGapAlertRepeatMs = this.numericSetting('REPLICA_GAP_ALERT_REPEAT_MS', 21600000, 0);

        // Validated table names returned by the primary source's /schema endpoint.
        // null means no source schema has been observed, so a missing-table verdict
        // would be unknown rather than empty.
        this._sourceTables = null;

        // Throttled gap logging. On an inherently fast chain (e.g. Dogecoin
        // testnet, which mints blocks at ~10/sec and is tens of millions of
        // blocks high) the replica perpetually trails the live tip, so every
        // incoming block while behind would otherwise emit a "block gap" /
        // "continuity" line (thousands per minute, burying real faults in the
        // journal). Trailing-while-catching-up is a NORMAL condition, not an
        // error: we log the first occurrence, then at most one summary line per
        // _gapLogIntervalMs, folding the suppressed count into it.
        this._gapLogIntervalMs = Number(this.config['GAP_LOG_INTERVAL_MS'] || 30000);
        this._gapLogLastAt     = 0;
        this._gapLogSuppressed = 0;
    }

    // Throttled logger for normal catch-up lag (see constructor). Collapses the
    // per-block gap/continuity flood into one summary line per window. `now` is
    // injected by tests; production omits it and uses the wall clock.
    logGap(message, now){
        now = (typeof now === 'number') ? now : Date.now();
        if(this._gapLogLastAt && (now - this._gapLogLastAt) < this._gapLogIntervalMs){
            this._gapLogSuppressed++;
            return;
        }
        let suffix = this._gapLogSuppressed > 0
            ? ' (+' + this._gapLogSuppressed + ' similar in last ' +
              Math.round((now - this._gapLogLastAt) / 1000) + 's)'
            : '';
        getLogger().info(message + suffix);
        this._gapLogLastAt = now;
        this._gapLogSuppressed = 0;
    }

    // Start the client sync loop.
    // Surface the replica's data-integrity posture at startup. The only defense
    // that actually REJECTS fabricated content is cross-source hash divergence
    // (2+ sources, VERIFY_HASHES, HALT_ON_DIVERGENCE). With a single source the
    // independent recompute only re-derives the local rows and compares them to
    // the hashes published by that same server (a server serving internally
    // consistent fake rows + matching fake hashes passes). The decoder path has
    // no hash rejection at all (completeness is row-count advisory only). None
    // of this is silently unsafe, but it is a trust assumption operators must
    // make deliberately, so say it out loud rather than burying it in docs.
    warnTrustPosture(){
        if(this.sources.length < 2){
            getLogger().warn(
                'SECURITY: ' + this.dbType + ' replica is running SINGLE-SOURCE (' +
                (this.sources[0] || '<none>') + '). Content integrity rests entirely on TLS trust ' +
                'of that one server. Cross-source divergence detection is INACTIVE, and the local ' +
                'recompute only checks rows against hashes published by the same server. Configure ' +
                '2+ independent SYNC_SOURCES for Byzantine integrity.'
            );
        }
        if(this.dbType === 'decoder'){
            getLogger().warn(
                'SECURITY: decoder replication has no hash-based rejection. Completeness is ' +
                'row-count advisory only (a shortfall is logged, never rejected). A decoder replica ' +
                'trusts its source(s) for row content. Treat decoder sources as trusted infrastructure.'
            );
        }
        // Cross-source quorum only defends against a MINORITY of Byzantine sources; if
        // every configured source colludes on the same fabrication, agreement is
        // unanimous and wrong. Only the checkpoint-quorum anchor breaks that, because
        // its trust root is the pinned federation set, not the sources. Warn a
        // consensus-relevant indexer replica that runs with the anchor off or with an
        // empty pinned set, so the "I have N sources therefore I am safe" operator
        // learns that N colluding sources still need the anchor.
        if(this.dbType === 'indexer' && this.config['VERIFY_RECOMPUTE'] !== false){
            let pinned = getPinnedValidators(this.chain, this.network);
            let havePinned = Array.isArray(pinned) && pinned.length > 0;
            let quorumOn = this.checkpointQuorumOn();
            if(!quorumOn || !havePinned){
                getLogger().warn(
                    'SECURITY: ' + this.chain + '/' + this.network + '/indexer replica has NO active ' +
                    'checkpoint-quorum anchor (' +
                    (!quorumOn ? 'VERIFY_CHECKPOINT_QUORUM is off'
                        : 'no pinned validator set configured') +
                    '). Cross-source quorum only outvotes a MINORITY of Byzantine sources; if ALL ' +
                    'configured sources collude they agree unanimously and wrong. The federation ' +
                    'checkpoint anchor is the only trust root that catches all-sources-collude. Enable ' +
                    'VERIFY_CHECKPOINT_QUORUM with a pinned validator set for any consensus-relevant replica.'
                );
            }
        }
    }

    // One-time startup WARN naming every per-block replicated table this replica's
    // schema lacks.
    //
    // The errno-1146 tolerance in every apply path is correct and stays: an older
    // replica schema must not wedge on a table the source has gained. What it costs
    // is that the gap is SILENT. The replica keeps reporting halted:false and
    // lag_blocks:0 while entire tables never arrive, `verifyTableCounts` cannot see
    // it (it only compares tables the source published a count for against local
    // counts, and a source-side count for a table this replica lacks reads as a
    // count shortfall at best), and the only trace is a repeating ER_NO_SUCH_TABLE
    // stack per table per apply. That shape on mainnet is a data-completeness
    // failure no monitor would catch: observed 2026-07-29/30 on regtest replicas,
    // where the six BET tables logged ~480 error lines in 20 minutes under a green
    // status endpoint.
    //
    // So: say it ONCE, loudly, by name, at startup, and publish the same list on
    // /status (api.buildStatusRow) so a monitor alerts on the array rather than on
    // log-scraped stack traces. Advisory only: never halts, never throws, and a
    // failure to read the table listing leaves the list null (unknown), never [].
    async warnMissingTables(){
        try {
            let present = await this.db.listExistingTables();
            let missing = replicatedTables.missingReplicatedTables(
                present, this.dbType, this._sourceTables
            );
            this._missingTables = missing;
            if(missing && missing.length){
                getLogger().warn('MISSING_REPLICATED_TABLES: ' + this.chain + '/' + this.network + '/' +
                    this.dbType + ' replica schema is missing ' + missing.length +
                    ' source table(s) that this build replicates per block: ' + missing.join(', ') +
                    '. Rows for these tables are SKIPPED (errno 1146 is tolerated so a schema gap ' +
                    'cannot wedge the replica), so replication is partial while /status still ' +
                    'reports halted:false. Migrate this replica to the source schema; the same ' +
                    'list is published as /status missing_tables.');
            }
        } catch(e){
            this._missingTables = null;
            getLogger().error(util.format('Missing-table check failed for ' + this.chain + '/' + this.network + '/' +
                this.dbType + ' (advisory, continuing):', e.message));
        }
    }

    // Source-side per-block replicated tables absent from this replica's schema,
    // or null when the check has not run or either table listing is unknown.
    getMissingTables(){ return this._missingTables === undefined ? null : this._missingTables; }

    // Multi-source Byzantine quorum helpers.

    // Stable comparison key for a source's committed hash tuple.
    hashTupleKey(h){
        if(!h) return 'null';
        return String(h.ledger_hash) + '|' + String(h.actions_hash) + '|' + String(h.contract_hash) +
            '|' + String(h.state_hash == null ? null : h.state_hash);
    }

    // Comparison key for a source's ledger/actions/contract hashes alone.
    baseTupleKey(h){
        if(!h) return 'null';
        return String(h.ledger_hash) + '|' + String(h.actions_hash) + '|' + String(h.contract_hash);
    }

    // Vote key for a report within one tally. A null state_hash is no evidence (a source
    // ships it null below its burst tip), so it joins the one state_hash its base tuple
    // carries; beside two or more distinct ones it keeps its own key and abstains.
    voteKey(h, baseStates){
        let states = h ? baseStates.get(this.baseTupleKey(h)) : null;
        if(h && h.state_hash == null && states && states.size === 1)
            return this.baseTupleKey(h) + '|' + String([...states][0]);
        return this.hashTupleKey(h);
    }

    // Sources still eligible to vote (configured minus evicted).
    activeSourceCount(){ return this.sources.length - this._evictedSources.size; }

    activeSourceIndices(){
        let indices = [];
        for(let i = 0; i < this.sources.length; i++){
            if(!this._evictedSources.has(i)) indices.push(i);
        }
        return indices;
    }

    primarySourceIndex(){
        let active = this.activeSourceIndices();
        if(this._preferredSourceIndex !== null && active.includes(this._preferredSourceIndex))
            return this._preferredSourceIndex;
        return active[0];
    }

    primarySource(){
        let index = this.primarySourceIndex();
        return index === undefined ? undefined : this.sources[index];
    }

    bootstrapPeerIndices(sourceIndex){
        let active = this.activeSourceIndices();
        let at = active.indexOf(sourceIndex);
        if(at < 0) return active;
        return active.slice(at + 1).concat(active.slice(0, at));
    }

    // Effective quorum, clamped to the number of active (non-evicted) sources so an
    // eviction lowers the denominator rather than making quorum permanently unreachable.
    effectiveQuorum(){ return Math.min(this.sourceQuorum, Math.max(1, this.activeSourceCount())); }

    // True when a source's block or reorg needs cross-source agreement: a multi-source
    // indexer with hash verification. Decoder and single-source replicas apply directly.
    sourceQuorumActive(){
        return this.dbType === 'indexer' && !!this.config['VERIFY_HASHES'] && this.activeSourceCount() > 1;
    }

    // True when a source-reported reorg needs cross-source agreement. Unlike blocks,
    // this covers the decoder too: a reorg unwinds committed rows and needs no
    // synthetic hashes to be voted on, so any multi-source replica waits for quorum.
    sourceReorgQuorumActive(){
        if(this.activeSourceCount() <= 1) return false;
        return this.dbType === 'decoder' || this.sourceQuorumActive();
    }

    // Record a divergence strike against a source for a block, prune the sliding
    // window, and evict once the threshold is reached (subject to the keep-quorum-
    // viable guard). Idempotent per (source, block).
    strikeSource(sourceIndex, blockIndex){
        if(this._evictedSources.has(sourceIndex)) return;
        let strikes = this._sourceStrikes.get(sourceIndex) || [];
        if(!strikes.length || strikes[strikes.length - 1] !== blockIndex) strikes.push(blockIndex);
        // Prune strikes older than the sliding window.
        let floor = blockIndex - this._sourceStrikeWindow;
        strikes = strikes.filter(b => b > floor);
        this._sourceStrikes.set(sourceIndex, strikes);
        getLogger().warn('SOURCE STRIKE: ' + (this.sources[sourceIndex] || ('#' + sourceIndex)) +
            ' dissented from the quorum majority at block ' + blockIndex + ' (' + strikes.length + '/' +
            this._sourceEvictThreshold + ' within ' + this._sourceStrikeWindow + ' blocks) for ' +
            this.chain + '/' + this.network + '/' + this.dbType);
        if(strikes.length >= this._sourceEvictThreshold) this.evictSource(sourceIndex);
    }

    // Evict a Byzantine-suspected source: remove it from the active quorum denominator,
    // close its WebSocket (reconnect is suppressed for evicted sources), and alert.
    // Never evicts below two active sources, or cross-source verification collapses to
    // a single-source posture.
    evictSource(sourceIndex){
        if(this._evictedSources.has(sourceIndex)) return;
        let label = this.sources[sourceIndex] || ('#' + sourceIndex);
        if(this.activeSourceCount() - 1 < 2){
            getLogger().error('SOURCE EVICTION SUPPRESSED: ' + label + ' reached the strike threshold but ' +
                'evicting it would leave fewer than 2 active sources for ' + this.chain + '/' + this.network +
                '/' + this.dbType + '. Retaining it; per-block no-source-quorum halts still guard safety.');
            return;
        }
        this._evictedSources.add(sourceIndex);
        this.cancelReconnect(sourceIndex);
        this.forgetSourceRetry(sourceIndex);
        this._sourcesNeedingRecovery.delete(sourceIndex);
        if(this._provenWsSources) this._provenWsSources.delete(sourceIndex);
        this._sourceStrikes.delete(sourceIndex);
        this.clearStreamWatchdog(sourceIndex);
        let ws = this.wsConns[sourceIndex];
        if(ws){
            try { ws.close(); } catch(e){ /* best-effort */ }
        }
        getLogger().error('================================================================');
        getLogger().error('SOURCE EVICTED: ' + label + ' for ' + this.chain + '/' + this.network + '/' + this.dbType);
        getLogger().error('It reached ' + this._sourceEvictThreshold + ' divergence strikes within ' +
            this._sourceStrikeWindow + ' blocks (dissented from the quorum majority). Its WebSocket is');
        getLogger().error('closed and it is removed from the active quorum denominator (now ' +
            this.activeSourceCount() + ' active source(s)). A quorum still stands behind every applied');
        getLogger().error('block. Investigate the evicted source for a fork/Byzantine fault.');
        getLogger().error('================================================================');
    }

    // /status getters for the Byzantine quorum surface.
    getSourceQuorum(){ return this.effectiveQuorum(); }
    getConfiguredSourceCount(){ return this.sources.length; }
    getActiveSourceCount(){ return this.activeSourceCount(); }
    getEvictedSources(){ return [...this._evictedSources].map(i => this.sources[i] || ('#' + i)); }
    getSourcesAgreeing(){ return this._lastSourcesAgreeing; }

    installStartupHalt(prior){
        this._halted = {
            blockIndex: Number(prior.block_index), reason: prior.reason,
            mismatches: this.safeParse(prior.mismatches), sources: this.safeParse(prior.sources),
            at: prior.detected_at
        };
    }

    armStopSignal(){
        if(this._stopSignal) return;
        this._stopSignal = new Promise(resolve => { this._resolveStopSignal = resolve; });
    }

    sleepUntilStop(ms){
        if(!this._stopSignal) return this.util.sleep(ms);
        return Promise.race([this.util.sleep(ms), this._stopSignal]);
    }

    async waitForStartupHalt(){
        while(this.running && this._halted){ await this.sleepUntilStop(5000); }
        if(!this.running || this._stopping) return 'stop';
        return this._halted ? 'stop' : 'restart';
    }

    async retryStartupHaltRead(){
        let haltRetryDelay = 5000;
        while(this.running && this._halted && this._halted.reason === 'halt-state-check-failed'){
            await this.sleepUntilStop(haltRetryDelay);
            if(!(this.running && this._halted && this._halted.reason === 'halt-state-check-failed')) break;
            try {
                const prior = await this.db.getActiveHalt(this.dbType);
                if(!prior){
                    getLogger().info('halt-state check recovered for ' + this.chain + '/' + this.network +
                        '/' + this.dbType + ': sync_halt holds no active halt; resuming replication');
                    this._halted = null;
                    break;
                }
                this.installStartupHalt(prior);
                getLogger().error('halt-state check recovered for ' + this.chain + '/' + this.network +
                    '/' + this.dbType + ': HALTED on a prior consensus divergence at block ' +
                    prior.block_index + '. Not resuming until cleared. Detected at ' + prior.detected_at + '.');
                break;
            } catch(e2){
                haltRetryDelay = Math.min(haltRetryDelay * 2, 60000);
            }
        }
    }

    async resolveStartupHalt(){
        // A persisted divergence halt keeps the client idle until an operator clears it.
        try {
            const prior = await this.db.getActiveHalt(this.dbType);
            if(!prior) return 'continue';
            this.installStartupHalt(prior);
            getLogger().error('ClientSync is HALTED on a prior consensus divergence at block ' +
                prior.block_index + ' (' + this.chain + '/' + this.network + '/' + this.dbType +
                '). Not resuming until cleared. Detected at ' + prior.detected_at + '.');
            return await this.waitForStartupHalt();
        } catch(e){
            // An uncertain halt-state read blocks replication until an authoritative read succeeds.
            getLogger().error(util.format('halt-state check failed; staying HALTED (fail-closed) until it can be read:', e));
            this._halted = {
                blockIndex: -1, reason: 'halt-state-check-failed',
                mismatches: [], sources: [], at: null
            };
            await this.retryStartupHaltRead();
            return this.waitForStartupHalt();
        }
    }

    async synchronizeStoredReplica(){
        try {
            this.lastAppliedBlock = await this.db.getLastBlock(null, { rethrow: true });
        } catch(e){
            // A brand-new replica has no blocks table until bootstrap applies the
            // schema. Every other read fault must reach the supervised restart.
            if(!(e && e.errno === 1146)) throw e;
            this.lastAppliedBlock = null;
        }
        if(this._stopping) return 'stopped';
        // A halt whose sync_halt write never landed comes back from its sync_state copy,
        // before the empty-replica bootstrap as well: a sync_halt row blocks a re-seed at
        // startup, and its copy blocks it the same way.
        if(await this.restorePendingHalt()) return 'halted';
        if(this._stopping) return 'stopped';
        if(await this.resumePendingRewind() === 'halted') return 'halted';
        if(this.lastAppliedBlock === null){
            // A configured truncation depth selects recent-height bootstrap.
            if(this._truncatedDepth >= 1){
                getLogger().info('No local data found; bootstrapping ' + this.chain + '/' + this.network +
                    ' from recent height (SYNC_BOOTSTRAP_DEPTH=' + this._truncatedDepth + ', truncated replica)...');
                await this.bootstrapFromHeightRetry(this._truncatedDepth);
            } else {
                getLogger().info('No local data found, bootstrapping from full snapshot...');
                await this.bootstrapFromSnapshot();
            }
            return this._stopping ? 'stopped' : undefined;
        }
        // Resume applies the source schema before incremental rows reach the replica.
        let source = typeof this.primarySource === 'function' ? this.primarySource() : this.sources[0];
        await this.fetchAndApplySchema(source);
        if(this._stopping) return 'stopped';
        if(await this.healTailLookupsBeforeWalk(source, this.lastAppliedBlock) !== 'ok') return;
        if(this._stopping) return 'stopped';
        if(await this.resumeSnapshotCrossCheck() === 'halted') return 'halted';
        // Every committed block above the last verified one recomputes before any catch-up:
        // the process may have stopped between a commit and its verification. A halt or a
        // hold leaves the replica at its stored tip; live-follow re-heals before it walks.
        if(await this.verifyUnverifiedTail() !== 'ok') return;
        if(this._stopping) return 'stopped';
        getLogger().info('Resuming from block ' + this.lastAppliedBlock);
        await this.incrementalCatchUp(this.lastAppliedBlock + 1);
    }

    ensureLiveFollowTip(){
        if(!Number.isSafeInteger(this.lastAppliedBlock) || this.lastAppliedBlock < 0){
            throw new Error('Refusing to enter live-follow: replica still empty after bootstrap for ' +
                this.chain + '/' + this.network + '/' + this.dbType +
                ' (invalid tip ' + String(this.lastAppliedBlock) + ')');
        }
    }

    async prepareLiveFollow(){
        // Missing-table warnings run after bootstrap or catch-up applies the source schema.
        await this.warnMissingTables();
        this.lastHashes = await this.db.getBlockHashRow(this.lastAppliedBlock);
    }

    beginLiveFollow(){
        // The dispensers wall clock begins when live-follow begins.
        if(this.dbType === 'decoder') this._dispenserClockArmedAt = Date.now();
        if(this._liveFollowCatchUpTimer){
            clearInterval(this._liveFollowCatchUpTimer);
            this._liveFollowCatchUpTimer = null;
        }
        if(this.dbType !== 'indexer'){
            this.connectWebSockets();
            return;
        }
        let catchUpInterval = Number(this.config['WS_STATUS_INTERVAL']);
        if(!Number.isFinite(catchUpInterval) || catchUpInterval <= 0) catchUpInterval = 60000;
        this._liveFollowCatchUpTimer = setInterval(() => {
            if(!this.running || this._stopping || this._catchUpInFlight) return;
            Promise.resolve(this.incrementalCatchUp(this.lastAppliedBlock + 1, true))
                .catch(e => this.handleWsChainError(e));
        }, catchUpInterval);
        if(typeof this._liveFollowCatchUpTimer.unref === 'function') this._liveFollowCatchUpTimer.unref();
        this.connectWebSockets();
    }

    async runStartupStep(){
        const haltAction = await this.resolveStartupHalt();
        if(this._stopping || haltAction === 'stop') return 'stop';
        if(haltAction === 'restart') return 'restart';

        // Durable client guards load before the resume branch can apply more blocks.
        if(await this.holdForDurableStartupState() === 'stop' || this._stopping) return 'stop';
        if(await this.holdForRollbackGuardState() === 'stop' || this._stopping) return 'stop';
        const replicaAction = await this.synchronizeStoredReplica();
        if(this._stopping || replicaAction === 'stopped') return 'stop';
        // An operator can clear the synthetic copy-read halt while its retry sleeps.
        // Re-run every startup guard rather than entering live-follow without catch-up.
        if(replicaAction === 'halted' && !this._halted){
            return this.running ? 'restart' : 'stop';
        }
        // A halt restored before the bootstrap leaves the replica empty, and one whose copy
        // could not be read is not yet known: idle on it as on a sync_halt row, and start
        // over once an operator clears a halt that cannot recover by retrying.
        if(this._halted && (this.lastAppliedBlock === null || this._halted.reason === 'halt-state-check-failed')){
            return await this.waitForStartupHalt();
        }
        if(this._stopping) return 'stop';
        this.ensureLiveFollowTip();
        await this.prepareLiveFollow();
        if(this._stopping) return 'stop';
        this.beginLiveFollow();
        return 'started';
    }

    async runStartupPhase(){
        while(!this._stopping){
            const result = await this.runStartupStep();
            if(result !== 'restart') return result;
        }
        return 'stop';
    }

    async start(){
        if(this._stopping) return;
        this.armStopSignal();
        this.running = true;
        getLogger().info('ClientSync starting for ' + this.chain + '/' + this.network + '/' + this.dbType);
        this.warnTrustPosture();

        const startupWork = this.runStartupPhase();
        this._startupWork = startupWork;
        let result;
        try { result = await startupWork; }
        finally { if(this._startupWork === startupWork) this._startupWork = null; }
        if(result !== 'started' || this._stopping) return;

        while(this.running){
            await this.sleepUntilStop(5000);
        }
    }

    // Stop following. Everything that halts intake happens before this returns; the
    // returned promise settles once in-flight work (a live apply and its verification,
    // a catch-up pass, a verified-tip walk, the WS event the chain is running) has
    // finished, so the service drain closes the pools only after it. WS events still
    // queued behind it are dropped, not run; the next start catches up past them. A
    // drain cut short is still safe: the verified-tip marker has not risen past any
    // block whose verification did not finish.
    stop(){
        this.running = false;
        this._stopping = true;
        if(this._resolveStopSignal) this._resolveStopSignal();
        if(this._liveFollowCatchUpTimer){
            clearInterval(this._liveFollowCatchUpTimer);
            this._liveFollowCatchUpTimer = null;
        }
        this.cancelHaltPersistRetry();
        stopDivergenceApply(this);
        for(const timer of this._reconnectTimers.values()) clearTimeout(timer);
        for(const timer of this._streamWatchdogs.values()) clearTimeout(timer);
        this._reconnectTimers.clear();
        this._streamWatchdogs.clear();
        this.forgetSourceRetry();
        this._sourceLastWsEventAt.clear();
        this._sourceLastReportedTip.clear();
        this._sourcesNeedingRecovery.clear();
        if(this._provenWsSources) this._provenWsSources.clear();
        if(this._hbTimer){
            clearTimeout(this._hbTimer);
            this._hbTimer = null;
        }
        for(let ws of this.wsConns){
            try { ws.close(); } catch(e){}
        }
        this.wsConns = [];
        return this.drainInFlightWork();
    }

    async drainInFlightWork(){
        const work = [...this._inFlightWork, this._catchUpInFlight, this._tailVerify, this._applyLock,
            this._wsEventChain, this._startupWork];
        await Promise.allSettled(work.filter(Boolean));
    }

    // Run one live apply under the drain's accounting.
    async trackInFlight(promise){
        this._inFlightWork.add(promise);
        try { return await promise; }
        finally { this._inFlightWork.delete(promise); }
    }

    // Schedule an applied-block heartbeat (debounced). Flushes immediately once at
    // least 10 blocks have been applied since the last report; otherwise arms a 5s
    // timer so a trickle of blocks still gets reported without a per-block send.
    scheduleHeartbeat(){
        if(this._hbLastSentBlock === null ||
           (this.lastAppliedBlock - this._hbLastSentBlock) >= 10){
            this.flushHeartbeat();
        } else if(!this._hbTimer){
            this._hbTimer = setTimeout(() => {
                this._hbTimer = null;
                this.flushHeartbeat();
            }, 5000);
        }
    }

    // Send the current applied height to every open source connection. Best-effort:
    // a server running an older build simply ignores the message, and a failed send
    // is swallowed (the next heartbeat will carry the latest height anyway).
    // Also fires a REST POST /validator-heartbeat for named-validator tracking.
    flushHeartbeat(){
        if(this.lastAppliedBlock === null) return;
        if(this._hbTimer){
            clearTimeout(this._hbTimer);
            this._hbTimer = null;
        }
        let msg = JSON.stringify({ type: 'heartbeat', appliedBlock: this.lastAppliedBlock });
        for(let ws of this.wsConns){
            try {
                if(ws && ws.readyState === WebSocket.OPEN)
                    ws.send(msg);
            } catch(e){ /* best-effort */ }
        }
        this._hbLastSentBlock = this.lastAppliedBlock;

        // REST heartbeat: fire-and-forget to each configured source.
        for(let source of this.sources){
            this.sendRestHeartbeat(source).catch(() => {});
        }
    }

    // Credential for calls we make OUT to a source server, on every REST call and the
    // WebSocket handshake. SYNC_UPSTREAM_KEY, never SYNC_API_KEY: the latter guards
    // THIS process's own API, and using one value for both meant a host could not be
    // a guarded server and a client of a differently-keyed source at the same time.
    // Unset returns no header, which is what an unkeyed source expects, so nothing
    // changes on a fleet that has not armed its servers yet.
    upstreamHeaders(){
        let key = this.config['SYNC_UPSTREAM_KEY'];
        return key ? { Authorization: 'Bearer ' + key } : {};
    }

    // POST the current applied height to a source server's /validator-heartbeat endpoint.
    // Best-effort: errors are suppressed at the call site.
    async sendRestHeartbeat(source){
        let url = source + '/validator-heartbeat/' + this.dbType + '/' + this.chain + '/' + this.network;
        let body = {
            validator_id:       this.validatorId,
            applied_height:     this.lastAppliedBlock,
            applied_block_time: this.lastAppliedBlockTime
        };
        await axios.post(url, body, { timeout: 5000, headers: this.upstreamHeaders() });
    }

    async fetchAndApplySchema(source){
        getLogger().info('Fetching schema from ' + source + '...');
        let schema;
        try {
            let response = await this.fetchSchema(source);
            schema = response.data;
        } catch(e){
            // A fetch/transport failure is not a schema fault: the source may be
            // briefly unreachable. Leave it to the bootstrap retry/rotate loop.
            getLogger().error(util.format('Failed to fetch schema from ' + source + ':', e));
            return;
        }
        if(this._stopping) return;
        if(!schema || !schema.tables) return;

        let pending = this.collectSchemaTables(schema.tables);
        let lastErr = new Map();
        while(pending.length){
            let stillPending = [];
            let progressed = false;
            for(let { tableName, createSql } of pending){
                let attempt = 0;
                let succeeded = false;
                while(attempt <= SCHEMA_TRANSIENT_MAX_RETRIES){
                    try {
                        let exists = await this.db.findTableInSchema(tableName);
                        if(this._stopping) return;
                        if(exists.length === 0){
                            await this.db.doQuery(createSql);
                            getLogger().info('  Created table: ' + tableName);
                        } else {
                            // Propagates columns added upstream since bootstrap, outside any snapshot transaction.
                            await this.db.addMissingColumns(tableName, createSql);
                        }
                        lastErr.delete(tableName);
                        succeeded = true;
                        break;
                    } catch(e){
                        if(e.errno !== SCHEMA_TRANSIENT_ERRNO || attempt >= SCHEMA_TRANSIENT_MAX_RETRIES){
                            lastErr.set(tableName, e);
                            break;
                        }
                        let delay = SCHEMA_TRANSIENT_BASE_MS * Math.pow(2, attempt);
                        this.logSchemaRetry(tableName, delay, attempt);
                        await this.sleepUntilStop(delay);
                        attempt++;
                    }
                }
                if(succeeded) progressed = true;
                else stillPending.push({ tableName, createSql });
            }
            if(!progressed) break;
            pending = stillPending;
        }
        if(pending.length){
            await this.haltOnSchemaFailure(source, this.schemaFailureDetails(pending, lastErr));
            return;
        }
        getLogger().info('Schema applied from ' + source);
    }

    fetchSchema(source){
        let url = source + '/schema/' + this.dbType + '/' + this.chain + '/' + this.network;
        return axios.get(url, { headers: this.upstreamHeaders(), timeout: 30000 });
    }

    // Validates every name and DDL up front. The validated name set is kept for
    // missing-table checks because an older source legitimately omits newer tables.
    collectSchemaTables(tables){
        let sourceTables = new Set();
        let pending = [];
        const allowed = new Set(replicatedTables.getSchemaHealingTables(this.dbType));
        for(let tableName in tables){
            let createSql = tables[tableName];
            let idCheck = validation.validateIdentifier(tableName);
            if(!idCheck.valid){
                getLogger().error('Rejected table name from schema: ' + tableName + ' (' + idCheck.reason + ')');
                continue;
            }
            if(!allowed.has(tableName)){
                getLogger().error('Rejected non-replicated table from schema: ' + tableName);
                continue;
            }
            sourceTables.add(tableName);
            if(!createSql) continue;
            let ddlCheck = validation.validateCreateTableDdl(createSql, tableName);
            // Execute the statement rebuilt from parsed tokens, never the remote text.
            if(ddlCheck.valid) ddlCheck = parseCreateTableDdl(createSql, tableName, allowed);
            if(!ddlCheck.valid){
                getLogger().error('Rejected DDL for table ' + tableName + ': ' + ddlCheck.reason);
                continue;
            }
            pending.push({ tableName, createSql: ddlCheck.sql });
        }
        this._sourceTables = sourceTables;
        return pending;
    }

    logSchemaRetry(tableName, delay, attempt){
        getLogger().warn('Schema apply lock-timeout on ' + tableName +
            ' (errno 1205), retrying in ' + delay + 'ms (attempt ' +
            (attempt + 1) + '/' + SCHEMA_TRANSIENT_MAX_RETRIES + ')');
    }

    schemaFailureDetails(pending, lastErr){
        return pending.map(p => {
            let e = lastErr.get(p.tableName) || {};
            return { table: p.tableName, errno: e.errno || null, message: e.message || null };
        });
    }

    // Durable halt for an unrecoverable schema apply (distinct from the
    // consensus-divergence halt: same persistence + /status surface via
    // recordHalt/isHalted, but its own reason and messaging so operators are not
    // misled into chasing a forked chain). Reached only after the ordering
    // fixpoint AND after transient lock-timeouts have been retried with backoff,
    // so FK-ordering misses and brief ALTER contention never trigger it. Only
    // persistent faults (disk-full, permissions, malformed DDL, lock-timeout
    // that outlasts the retry cap) reach here.
    async haltOnSchemaFailure(source, failedTables){
        if(this._halted) return;
        let blockIndex = (this.lastAppliedBlock != null) ? this.lastAppliedBlock : 0;
        this._halted = {
            blockIndex, reason: 'schema-apply-failed',
            mismatches: failedTables || [], sources: [source],
            at: new Date().toISOString()
        };
        await this.persistHalt(this._halted);
        getLogger().error('================================================================');
        getLogger().error('SCHEMA APPLY HALT: ' + this.chain + '/' + this.network + '/' + this.dbType);
        getLogger().error('after the multi-pass apply these tables still could not be created');
        getLogger().error('or altered (a genuine DDL fault, not FK ordering): ' + JSON.stringify(failedTables));
        getLogger().error('the replica cannot build a complete schema, so a snapshot apply would');
        getLogger().error('loop forever on errno 1146/1054. HALTING (applying no further blocks).');
        getLogger().error('Operator must fix the DDL fault (disk, permissions, lock, malformed');
        getLogger().error('DDL) and clear the halt before this replica can resume.');
        getLogger().error('================================================================');
        this.pendingHashes.clear();
        this._strictConfirmPending.clear();
        for(let [, timer] of this._applyTimers) clearTimeout(timer);
        this._applyTimers.clear();
        this.clearAllPendingReorgs();
    }

    // Table and key of an apply duplicate-key failure (errno 1062) the applier named, or
    // null for any other error. An upsert absorbs its own row's key collision, so a 1062
    // means the UPDATE leg moved a key (markets.id) onto a value another replica row
    // holds. A plain insert (applyTable) that collides holds a row the source does not
    // hold at that key, such as a transaction kept from an orphaned fork whose tx_index
    // the source's chain reuses; the catch-up window can never land over it.
    upsertDuplicateKeyTarget(e){
        if(!e || e.errno !== 1062) return null;
        let table = typeof e.upsertTable === 'string' ? e.upsertTable
            : typeof e.applyTable === 'string' ? e.applyTable : null;
        if(table === null) return null;
        let m = /Duplicate entry '(.*?)' for key '([^']*)'/.exec(String(e.sqlMessage || e.message || ''));
        return { table, entry: m ? m[1] : null, key: m ? m[2] : null };
    }

    // Halt when an apply fails on the same table and key twice with no successful apply
    // between (a collision no retry can clear); a first hit retries.
    async noteUpsertDuplicateKey(source, e){
        let target = this.upsertDuplicateKeyTarget(e);
        if(!target) return false;
        let kind = typeof e.upsertTable === 'string' ? 'Upsert full-dump' : 'Incremental apply';
        let id = target.table + '|' + target.key + '|' + target.entry;
        let repeat = (this._upsertDupKeyTarget === id);
        this._upsertDupKeyTarget = id;
        if(!repeat){
            getLogger().warn(kind + ' of ' + target.table + ' hit a duplicate key (' +
                target.entry + ' on ' + target.key + '); retrying once before halting');
            return false;
        }
        // Reset so a replica resumed after an operator clear gets its one retry again.
        this._upsertDupKeyTarget = null;
        await this.haltOnUpsertDuplicateKey(source, target, kind);
        return true;
    }

    // Durable halt for a repeating upsert duplicate key: same recordHalt/isHalted
    // persistence and /status surface as the schema-apply halt, its own reason.
    async haltOnUpsertDuplicateKey(source, target, kind){
        if(this._halted) return;
        let blockIndex = (this.lastAppliedBlock != null) ? this.lastAppliedBlock : 0;
        let detail = [target];
        this._halted = {
            blockIndex, reason: 'apply-duplicate-key',
            mismatches: detail, sources: [source],
            at: new Date().toISOString()
        };
        await this.persistHalt(this._halted);
        getLogger().error('================================================================');
        getLogger().error('UPSERT DUPLICATE KEY HALT: ' + this.chain + '/' + this.network + '/' + this.dbType);
        getLogger().error('the ' + target.table + ' full-dump from ' + source + ' failed twice on duplicate entry ' +
            target.entry + ' for key ' + target.key + ': a replica row already holds a key the');
        getLogger().error('source assigns to a different row (id-space skew from a source re-index, a');
        getLogger().error('cross-source bootstrap, or a row the source deleted and this replica kept).');
        getLogger().error('Retrying the same payload cannot clear it. HALTING (applying no further blocks).');
        getLogger().error('Operator must re-bootstrap this replica or reconcile the colliding row, then clear the halt.');
        getLogger().error('================================================================');
        this.pendingHashes.clear();
        this._strictConfirmPending.clear();
        for(let [, timer] of this._applyTimers) clearTimeout(timer);
        this._applyTimers.clear();
        this.clearAllPendingReorgs();
    }

    isLookupPageOverflow(e){
        return !!(e && e.lookupPageOverflow);
    }

    // Seconds the source says to wait after a 429, or null when the error is not
    // a rate-limit. Reads Retry-After first, then express-rate-limit's
    // RateLimit-Reset; returns 0 when neither header is present so the caller can
    // still report the 429 itself.
    rateLimitRetryAfterSeconds(e){
        let resp = e && e.response;
        if(!resp || resp.status !== 429) return null;
        let headers = resp.headers || {};
        let raw = headers['retry-after'] !== undefined ? headers['retry-after'] : headers['ratelimit-reset'];
        let secs = parseInt(raw, 10);
        return Number.isFinite(secs) && secs >= 0 ? secs : 0;
    }

    // Durable halt for a full snapshot that no longer fits under
    // SNAPSHOT_MAX_CONTENT (same recordHalt/isHalted persistence and /status
    // surface as the schema-apply halt, its own reason so an operator is not sent
    // chasing DDL). Reached only from the bootstrap path, where the payload size
    // is a property of the chain rather than of this attempt, so no retry, source
    // rotation, or process restart can change the outcome.
    async haltOnSnapshotTooLarge(source, cause, bootstrapDepth){
        if(this._halted) return;
        let blockIndex = (this.lastAppliedBlock != null) ? this.lastAppliedBlock : 0;
        let overflow = { limit_bytes: this.config['SNAPSHOT_MAX_CONTENT'] || null,
                         message: (cause && cause.message) || null };
        if(bootstrapDepth !== undefined) overflow.bootstrap_depth = bootstrapDepth;
        let detail = [overflow];
        this._halted = {
            blockIndex, reason: 'snapshot-too-large',
            mismatches: detail, sources: [source],
            at: new Date().toISOString()
        };
        await this.persistHalt(this._halted);
        getLogger().error('================================================================');
        getLogger().error('SNAPSHOT TOO LARGE HALT: ' + this.chain + '/' + this.network + '/' + this.dbType);
        if(bootstrapDepth !== undefined){
            getLogger().error('the truncated bootstrap window (SYNC_BOOTSTRAP_DEPTH=' + bootstrapDepth +
                ' blocks) from ' + source + ' exceeds SNAPSHOT_MAX_CONTENT (' +
                (this.config['SNAPSHOT_MAX_CONTENT'] || 'unset') + ' bytes).');
            getLogger().error('retrying cannot shrink this window. HALTING (applying no further blocks).');
            getLogger().error('Operator must lower SYNC_BOOTSTRAP_DEPTH or raise SNAPSHOT_MAX_CONTENT, then clear the halt.');
        } else {
            getLogger().error('the full-history snapshot from ' + source + ' exceeds SNAPSHOT_MAX_CONTENT (' +
                (this.config['SNAPSHOT_MAX_CONTENT'] || 'unset') + ' bytes).');
            getLogger().error('every source serves the same payload, so retrying, rotating sources, or');
            getLogger().error('restarting the process cannot get past this. HALTING (applying no further');
            getLogger().error('blocks) rather than crash-looping and exhausting the source snapshot budget.');
            getLogger().error('Operator must either reseed this replica as a truncated one');
            getLogger().error('(SYNC_BOOTSTRAP_DEPTH) or raise SNAPSHOT_MAX_CONTENT, then clear the halt.');
        }
        getLogger().error('================================================================');
        this.pendingHashes.clear();
        this._strictConfirmPending.clear();
        for(let [, timer] of this._applyTimers) clearTimeout(timer);
        this._applyTimers.clear();
        this.clearAllPendingReorgs();
    }

    async haltOnCatchUpTooLarge(source, sinceBlock, dbTip, cause, attempted){
        if(this._halted) return;
        let detail = [{
            limit_bytes: this.config['SNAPSHOT_MAX_CONTENT'] || null,
            since_block: sinceBlock,
            depth: this._truncatedDepth,
            message: (cause && cause.message) || null
        }];
        this._halted = {
            blockIndex: dbTip, reason: 'catch-up-too-large',
            mismatches: detail, sources: [...new Set([...(attempted || []), source])],
            at: new Date().toISOString()
        };
        await this.persistHalt(this._halted);
        getLogger().error('================================================================');
        getLogger().error('CATCH-UP TOO LARGE HALT: ' + this.chain + '/' + this.network + '/' + this.dbType);
        getLogger().error('the truncated replica already holds rows through block ' + dbTip + ', and its catch-up');
        getLogger().error('from block ' + sinceBlock + ' exceeds SNAPSHOT_MAX_CONTENT. Re-seeding a new height');
        getLogger().error('window on top would leave unfetched blocks marked verified, so the replica is HALTING.');
        getLogger().error('Operator must wipe this replica database and restart it to seed an empty window with');
        getLogger().error('SYNC_BOOTSTRAP_DEPTH, or raise SNAPSHOT_MAX_CONTENT, then clear the halt.');
        getLogger().error('================================================================');
        stopDivergenceApply(this);
    }

    async haltOnLookupPageTooLarge(source, cause){
        if(this._halted) return;
        const overflow = (cause && cause.lookupPageOverflow) || {};
        const blockIndex = Number.isInteger(this.lastAppliedBlock) ? this.lastAppliedBlock : 0;
        this._halted = {
            blockIndex, reason: 'lookup-page-too-large',
            mismatches: [{
                limit_bytes: this.config['SNAPSHOT_MAX_CONTENT'] || null,
                table: overflow.table || null,
                after_id: Number.isInteger(overflow.afterId) ? overflow.afterId : null,
                page_size: Number.isInteger(overflow.pageSize) ? overflow.pageSize : null,
                message: (cause && cause.message) || null
            }],
            sources: [source], at: new Date().toISOString()
        };
        await this.persistHalt(this._halted);
        getLogger().error('================================================================');
        getLogger().error('LOOKUP PAGE TOO LARGE HALT: ' + this.chain + '/' + this.network + '/' + this.dbType);
        getLogger().error('the ' + (overflow.table || 'lookup') + ' page after id ' +
            (Number.isInteger(overflow.afterId) ? overflow.afterId : 'unknown') + ' with LOOKUP_PAGE_SIZE=' +
            (overflow.pageSize || this.lookupPageSize()) + ' exceeds SNAPSHOT_MAX_CONTENT (' +
            (this.config['SNAPSHOT_MAX_CONTENT'] || 'unset') + ' bytes).');
        getLogger().error('Lower LOOKUP_PAGE_SIZE or raise SNAPSHOT_MAX_CONTENT, then clear the halt.');
        getLogger().error('The replica database does not need wiping or reseeding.');
        getLogger().error('================================================================');
        stopDivergenceApply(this);
    }

    // A missing table (errno 1146) or missing column (1054) during an apply
    // means the source's schema moved ahead of this replica since the last
    // reconciliation, so schema fetch/apply cannot be bootstrap-only.
    // fetchAndApplySchema runs at four call sites: the full-snapshot
    // bootstrap (bootstrapRotateSources), bootstrap-from-height
    // (bootstrapFromHeight), resume (start()), and this apply-time heal
    // itself. A server-side table addition can still wedge an
    // already-bootstrapped, not-yet-resumed replica on the first snapshot
    // carrying rows for it until this heal runs. Re-apply the source schema
    // (it CREATEs missing tables and ALTERs in missing columns) so the next
    // apply attempt can proceed, debounced to one heal per minute
    // (this._lastSchemaHeal below) so a failure the schema can't fix (e.g.
    // rejected DDL) can't hammer the /schema endpoint.
    async healSchemaIfStale(e){
        let errno = e ? e.errno : null;
        if(errno !== 1146 && errno !== 1054) return false;
        let now = Date.now();
        if(this._lastSchemaHeal && (now - this._lastSchemaHeal) < 60000) return false;
        this._lastSchemaHeal = now;
        getLogger().info('Apply failed on a schema gap (errno ' + errno + ') for ' +
            this.chain + '/' + this.network + '; re-applying source schema');
        let source = (typeof this.primarySource === 'function') ? this.primarySource() : this.sources[0];
        await this.fetchAndApplySchema(source);
        return true;
    }

    // Bootstrap from a full snapshot.
    //
    // Drives a bounded retry-with-backoff loop around bootstrapRotateSources (one
    // full pass over every configured source). A bootstrap that exhausts every
    // source must NEVER fall through and let start() enter live-follow on an empty
    // replica: that would apply the first live block onto an empty DB with all
    // continuity/fork/duplicate guards disabled (they are gated on
    // lastAppliedBlock !== null), durably halting (VERIFY_RECOMPUTE) or silently
    // orphaning every pre-bootstrap block. So:
    //   - success on any round -> return (lastAppliedBlock is committed)
    //   - all rounds exhausted -> THROW, propagating failure to start() and on to the
    //     supervisor (SyncService exits the process for a container restart)
    // This is the only recovery for the production single-source topology, where
    // there is no second source to rotate to and the old code returned normally.
    async bootstrapFromSnapshot(){
        if(this._stopping) return 'stopped';
        if(!this.primarySource()){
            getLogger().error('No sync sources configured');
            throw new BootstrapExhaustedError('Bootstrap failed: no sync sources configured for ' +
                this.chain + '/' + this.network + '/' + this.dbType);
        }

        // config.js always populates these three keys with clamped defaults
        // (5 / 2000 / 60000 via parseIntMin0/parseIntMin1), so no consumer-side
        // fallback is needed; trusting them keeps the default in one place.
        let maxRetries = this.config['BOOTSTRAP_MAX_RETRIES'];
        let baseMs = this.config['BOOTSTRAP_RETRY_BASE_MS'];
        let maxMs  = this.config['BOOTSTRAP_RETRY_MAX_MS'];

        for(let round = 0; ; round++){
            if(this._stopping) return 'stopped';
            const result = await this.bootstrapRotateSources();
            if(result === true){
                // Design choice: a full snapshot is not walked block by block (it can hold
                // the whole chain). The marker starts at its tip, which carries only the
                // bootstrap's own check (the source quorum when several are configured).
                await this.adoptVerifiedTip(this.lastAppliedBlock);
                await this.clearSnapshotPending();
                return;
            }
            if(this._stopping) return 'stopped';
            if(this._halted){
                // A halt was recorded mid-bootstrap (schema-apply fault, or a full
                // snapshot that cannot fit under SNAPSHOT_MAX_CONTENT). Retrying
                // cannot help in either case, so stop burning rounds: throw so
                // start()/SyncService restarts and start() lands in the durable
                // idle-halted state until an operator clears it.
                throw new Error('Bootstrap aborted by ' + this._halted.reason + ' halt for ' +
                    this.chain + '/' + this.network + '/' + this.dbType + '; operator must clear the halt');
            }
            if(result === 'blocked') return result;
            if(round >= maxRetries){
                // Exhausted all sources across every retry round. Do not return:
                // signal failure so start() never enters live-follow empty-handed.
                // Typed so a mid-stream caller (the WS event chain) can recognize
                // permanent exhaustion and escalate instead of swallowing it.
                throw new BootstrapExhaustedError('Bootstrap failed: all sync sources exhausted after ' +
                    (round + 1) + ' round(s) for ' + this.chain + '/' + this.network + '/' + this.dbType);
            }
            let delay = Math.min(maxMs, baseMs * Math.pow(2, round));
            getLogger().warn('Bootstrap round ' + (round + 1) + ' exhausted all sources for ' +
                this.chain + '/' + this.network + '/' + this.dbType + '; retrying in ' + delay + 'ms');
            await this.sleepUntilStop(delay);
            if(this._stopping) return 'stopped';
        }
    }

    async bootstrapDownloadSnapshot(source){
        let url = source + '/snapshot/' + this.dbType + '/' + this.chain + '/' + this.network;
        let response = await axios.get(url, {
            headers: this.upstreamHeaders(),
            responseType: 'arraybuffer',
            timeout: 600000, // 10 minute timeout for large snapshots
            decompress: true,
            maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
        });
        let jsonStr = decodeSnapshotBody(response.data,
            this.config['SNAPSHOT_MAX_CONTENT'], source);
        try {
            return JSON.parse(jsonStr.toString());
        } catch(parseErr){
            throw new Error('Snapshot download truncated or corrupt from ' + source +
                ' (JSON.parse failed; likely a network interruption mid-transfer): ' + parseErr.message);
        }
    }

    snapshotContentQuorumActive(snapshotData){
        return this.sourceQuorumActive() && this.activeSourceCount() >= 3 &&
            snapshotData && snapshotData.tables && typeof snapshotData.tables === 'object' &&
            !Array.isArray(snapshotData.tables);
    }

    snapshotContentDigest(snapshotData){
        const canonicalValue = value => {
            if(value === null || typeof value !== 'object') return JSON.stringify(value);
            if(Array.isArray(value)) return '[' + value.map(canonicalValue).join(',') + ']';
            return '{' + Object.keys(value).sort().map(key =>
                JSON.stringify(key) + ':' + canonicalValue(value[key])).join(',') + '}';
        };
        const hash = crypto.createHash('sha256');
        hash.update(canonicalValue({
            schema_version: snapshotData.schema_version,
            block_height: snapshotData.block_height
        }));
        for(const table of Object.keys(snapshotData.tables).sort()){
            const rows = snapshotData.tables[table];
            hash.update(JSON.stringify(table));
            if(!Array.isArray(rows)){
                hash.update(canonicalValue(rows));
                continue;
            }
            const xor = Buffer.alloc(32);
            const sum = Buffer.alloc(32);
            for(const row of rows){
                const rowHash = crypto.createHash('sha256').update(canonicalValue(row)).digest();
                let carry = 0;
                for(let i = 31; i >= 0; i--){
                    xor[i] ^= rowHash[i];
                    const total = sum[i] + rowHash[i] + carry;
                    sum[i] = total & 0xff;
                    carry = total >>> 8;
                }
            }
            hash.update(String(rows.length));
            hash.update(xor);
            hash.update(sum);
        }
        return hash.digest('hex');
    }

    async bootstrapSnapshotQuorum(snapshotSourceIndex, snapshotData){
        if(!this.snapshotContentQuorumActive(snapshotData))
            return { sourceIndex: snapshotSourceIndex, snapshotData };

        const needed = this.effectiveQuorum();
        const groups = new Map();
        const addVote = (sourceIndex, candidate) => {
            const digest = this.snapshotContentDigest(candidate);
            let group = groups.get(digest);
            if(!group){
                group = { digest, sourceIndex, snapshotData: candidate, voters: [] };
                groups.set(digest, group);
            }
            group.voters.push(sourceIndex);
            return group;
        };

        let winner = addVote(snapshotSourceIndex, snapshotData);
        if(winner.voters.length >= needed) return winner;

        for(const sourceIndex of this.bootstrapPeerIndices(snapshotSourceIndex)){
            try {
                const candidate = await this.bootstrapDownloadSnapshot(this.sources[sourceIndex]);
                if(!this.snapshotContentQuorumActive(candidate)){
                    getLogger().warn('Bootstrap snapshot from ' + this.sources[sourceIndex] +
                        ' is malformed and cannot vote in the content quorum');
                    continue;
                }
                winner = addVote(sourceIndex, candidate);
                if(winner.voters.length >= needed){
                    for(const group of groups.values()){
                        if(group.digest === winner.digest) continue;
                        for(const dissenter of group.voters){
                            getLogger().warn('Refusing bootstrap snapshot content from ' + this.sources[dissenter] +
                                ': it disagrees with the ' + needed + '-source quorum at block ' +
                                winner.snapshotData.block_height);
                            this.strikeSource(dissenter, winner.snapshotData.block_height);
                        }
                    }
                    return winner;
                }
            } catch(e){
                getLogger().warn(util.format('Bootstrap snapshot content vote failed from ' +
                    this.sources[sourceIndex] + ':', e));
            }
        }

        throw new Error('Bootstrap snapshot content quorum not reached: no identical payload from ' +
            needed + ' of ' + this.activeSourceCount() + ' active sources');
    }

    async bootstrapApplySnapshot(snapshotData, sourceIndex){
        const height = snapshotData && snapshotData.block_height;
        if(!Number.isSafeInteger(height) || height < 0){
            throw new Error('Full snapshot has invalid block_height (' + String(height) + ') for ' +
                this.chain + '/' + this.network + '/' + this.dbType + '; refusing to apply');
        }
        if(await this.checkTrainActivation(snapshotData.block_height)) return false;
        const result = await this.withApplyLock(async () => {
            if(this.incrementalCatchUpBlocked(snapshotData.block_height)) return 'blocked';
            await this.recordSnapshotPending(height, sourceIndex);
            // The full snapshot deletes every row before reinserting: a walk in flight
            // discards whatever it read, and the marker that vouched for the old rows
            // is durably lowered below the snapshot tip first (lower only: a stop
            // before the commit leaves the old rows in place). The tip is adopted
            // after the bootstrap checks pass.
            await this.beginRowRemoval(height - 1);
            try {
                if(this.incrementalCatchUpBlocked(snapshotData.block_height)) return 'blocked';
                await this.applier.applyFullSnapshot(snapshotData);
                await this.resetRollbackGuardState();
                return true;
            } finally {
                this.endRowRemoval();
            }
        });
        if(result === 'blocked') return result;
        this.lastAppliedBlock = snapshotData.block_height;
        await this.refreshTipHashes();
        await this.clearBootstrapBase();
        return true;
    }

    async bootstrapVerifyIndexerQuorum(snapshotSourceIndex){
        if(!this.config['VERIFY_HASHES']) return true;
        if(snapshotSourceIndex === undefined) snapshotSourceIndex = this.primarySourceIndex();
        let need = Math.max(0, this.effectiveQuorum() - 1);
        let agreed = 0;
        let candidates = this.bootstrapPeerIndices(snapshotSourceIndex);
        for(let i of candidates){
            if(agreed >= need) break;
            let verdict = await this.verifyAgainstSource(this.sources[i], this.lastAppliedBlock);
            if(this._halted) return false;
            if(verdict === 'agree') agreed++;
        }
        if(agreed < need){
            getLogger().warn('SECURITY: bootstrap cross-check reached only ' + (agreed + 1) +
                ' agreeing source(s) of the ' + this.effectiveQuorum() + ' required for quorum for ' +
                this.chain + '/' + this.network + '/indexer; proceeding on reachable sources, but the ' +
                'bootstrap tip is under-verified until live quorum forms.');
        }
        return true;
    }

    async bootstrapVerifySnapshot(snapshotSourceIndex){
        if(snapshotSourceIndex === undefined) snapshotSourceIndex = this.primarySourceIndex();
        let candidates = this.bootstrapPeerIndices(snapshotSourceIndex);
        if(!candidates.length) return true;
        if(this.dbType === 'indexer') return this.bootstrapVerifyIndexerQuorum(snapshotSourceIndex);
        // No reconcile has run on this path. The first-resume catch-up reconciles
        // dispensers before its gated count check, so omit that table here.
        for(let i of candidates){
            const result = await this.verifyDecoderCompleteness(this.sources[i], this.lastAppliedBlock,
                new Set(['dispensers']), { requireSnapshotHeight: true });
            if(result !== null) return true;
        }
        getLogger().warn('Decoder bootstrap cross-check could not read any alternate source for ' +
            this.chain + '/' + this.network + '; proceeding without a completeness reading.');
        return true;
    }

    async bootstrapHandleSourceFailure(source, attempt, e, sourceIndices){
        if(this._stopping) return 'stopped';
        if(this.isContentLengthOverflow(e)){
            await this.haltOnSnapshotTooLarge(source, e);
            return false;
        }
        let retryAfter = this.rateLimitRetryAfterSeconds(e);
        if(retryAfter !== null){
            getLogger().error('Bootstrap rate-limited (HTTP 429) by ' + source + ' for ' +
                this.chain + '/' + this.network + '/' + this.dbType +
                '; the source will not serve another full snapshot for ' + retryAfter + 's.');
        }
        getLogger().error(util.format('Bootstrap failed:', e));
        if(attempt < sourceIndices.length - 1){
            getLogger().info('Trying secondary source...');
            return this.bootstrapRotateSources(attempt + 1, sourceIndices);
        }
        getLogger().error('All sync sources exhausted after ' + (attempt + 1) + ' attempt(s)');
        return false;
    }

    // Runs one bounded pass over active sources without changing their stable indices.
    async bootstrapRotateSources(attempt, sourceIndices){
        if(this._stopping) return 'stopped';
        attempt = attempt || 0;
        if(!sourceIndices){
            sourceIndices = this.activeSourceIndices();
            let preferred = this.primarySourceIndex();
            if(preferred !== undefined)
                sourceIndices = [preferred].concat(sourceIndices.filter(i => i !== preferred));
        }
        let sourceIndex = sourceIndices[attempt];
        let source = sourceIndex === undefined ? undefined : this.sources[sourceIndex];
        if(!source) return false;

        await this.fetchAndApplySchema(source);
        if(this._stopping) return 'stopped';
        if(this._halted) return false;

        getLogger().info('Downloading full snapshot from ' + source + '...');
        try {
            let snapshotData = await this.bootstrapDownloadSnapshot(source);
            if(this._stopping) return 'stopped';
            const quorum = await this.bootstrapSnapshotQuorum(sourceIndex, snapshotData);
            snapshotData = quorum.snapshotData;
            const sourceChanged = quorum.sourceIndex !== sourceIndex;
            sourceIndex = quorum.sourceIndex;
            source = this.sources[sourceIndex];
            if(this._stopping) return 'stopped';
            if(sourceChanged){
                await this.fetchAndApplySchema(source);
                if(this._stopping) return 'stopped';
                if(this._halted) return false;
            }
            const applyResult = await this.bootstrapApplySnapshot(snapshotData, sourceIndex);
            if(applyResult === 'blocked') return applyResult;
            if(!applyResult) return false;
            if(!await this.bootstrapVerifySnapshot(sourceIndex)) return false;
            this._preferredSourceIndex = sourceIndex;
            getLogger().info('Bootstrap complete at block ' + this.lastAppliedBlock);
            return true;
        } catch(e){
            if(this._stopping) return 'stopped';
            return this.bootstrapHandleSourceFailure(source, attempt, e, sourceIndices);
        }
    }

    // Bounded retry-with-backoff wrapper around bootstrapFromHeight, mirroring
    // bootstrapFromSnapshot's contract: a truncated bootstrap that keeps failing
    // must NEVER fall through to live-follow on an empty replica. Success returns;
    // exhaustion THROWS, propagating to start() and on to the supervisor for a
    // clean container restart. Reuses BOOTSTRAP_* tuning.
    async bootstrapFromHeightRetry(depth){
        if(this._stopping) return 'stopped';
        if(!this.primarySource()){
            throw new BootstrapExhaustedError('Bootstrap-from-height failed: no sync sources configured for ' +
                this.chain + '/' + this.network + '/' + this.dbType);
        }
        // config.js always populates these three keys with clamped defaults
        // (5 / 2000 / 60000 via parseIntMin0/parseIntMin1), so no consumer-side
        // fallback is needed; trusting them keeps the default in one place.
        const maxRetries = this.config['BOOTSTRAP_MAX_RETRIES'];
        const baseMs = this.config['BOOTSTRAP_RETRY_BASE_MS'];
        const maxMs  = this.config['BOOTSTRAP_RETRY_MAX_MS'];
        const retryState = { committedSource: null };
        for(let round = 0; ; round++){
            if(this._stopping) return 'stopped';
            let result;
            try {
                if(retryState.committedSource){
                    result = await this.finishBootstrapFromHeight(retryState.committedSource);
                } else {
                    if(round > 0){
                        const storedTip = await this.db.getLastBlock(null, { rethrow: true });
                        if(storedTip !== null){
                            throw new BootstrapExhaustedError('Bootstrap-from-height refused to re-seed non-empty ' +
                                this.chain + '/' + this.network + '/' + this.dbType + ' replica at block ' + storedTip);
                        }
                    }
                    result = await this.bootstrapFromHeight(depth, retryState);
                }
                if(result === true) return; // success: tip committed
            } catch(e){
                if(this._stopping) return 'stopped';
                if(e instanceof BootstrapExhaustedError) throw e;
                if(this.isLookupPageOverflow(e))
                    await this.haltOnLookupPageTooLarge(this.primarySource(), e);
                else if(this.isContentLengthOverflow(e))
                    await this.haltOnSnapshotTooLarge(this.primarySource(), e, depth);
                getLogger().error(util.format('Bootstrap-from-height round ' + (round + 1) + ' failed for ' +
                    this.chain + '/' + this.network + ':', e));
            }
            if(this._halted){
                // A halt recorded before the window landed (the platform-train gate).
                // Retrying re-fetches the same window into the same refusal, so stop
                // burning rounds: throw so start()/SyncService restarts and start()
                // lands in the durable idle-halted state until an operator clears it.
                throw new Error('Bootstrap-from-height aborted by ' + this._halted.reason + ' halt for ' +
                    this.chain + '/' + this.network + '/' + this.dbType + '; operator must clear the halt');
            }
            if(result === 'blocked') return result;
            if(round >= maxRetries){
                throw new BootstrapExhaustedError('Bootstrap-from-height failed: exhausted after ' + (round + 1) +
                    ' round(s) for ' + this.chain + '/' + this.network + '/' + this.dbType);
            }
            const delay = Math.min(maxMs, baseMs * Math.pow(2, round));
            getLogger().warn('Bootstrap-from-height round ' + (round + 1) + ' failed for ' +
                this.chain + '/' + this.network + '; retrying in ' + delay + 'ms');
            await this.sleepUntilStop(delay);
            if(this._stopping) return 'stopped';
        }
    }

    async discoverBootstrapRange(source, depth){
        const statusUrl = source + '/status/' + this.dbType + '/' + this.chain + '/' + this.network;
        const statusResp = await axios.get(statusUrl, { headers: this.upstreamHeaders(), timeout: 30000 });
        const status = statusResp.data || {};
        // The incremental snapshot comes from the DB tip, with the last broadcast
        // position as a fallback when the source does not expose source_height.
        const tip = (typeof status.source_height === 'number') ? status.source_height
                : (typeof status.block_height === 'number') ? status.block_height : null;
        if(typeof tip !== 'number'){
            throw new Error('Bootstrap-from-height: source tip unavailable from ' + statusUrl);
        }
        const base = Math.max(0, tip - depth);
        getLogger().info('Bootstrap-from-height: source tip=' + tip + ', depth=' + depth +
            ', base=' + base + ' for ' + this.chain + '/' + this.network);
        return { tip, base };
    }

    async fetchBootstrapWindow(source, base){
        const url = source + '/snapshot/' + this.dbType + '/' + this.chain + '/' + this.network + '/since/' + base + '?skip_lookups=1';
        const response = await axios.get(url, {
            headers: this.upstreamHeaders(),
            responseType: 'arraybuffer',
            timeout: 600000,
            decompress: true,
            maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
        });
        let jsonStr = decodeSnapshotBody(response.data,
            this.config['SNAPSHOT_MAX_CONTENT'], source);
        try {
            return JSON.parse(jsonStr.toString());
        } catch(parseErr){
            throw new Error('Snapshot download truncated or corrupt from ' + source +
                ' (JSON.parse failed; likely a network interruption mid-transfer): ' + parseErr.message);
        }
    }

    async applyBootstrapWindow(snapshotData, base, tip, source){
        const activationHeight = (typeof snapshotData.block_height === 'number')
            ? snapshotData.block_height : tip;
        if(await this.checkTrainActivation(activationHeight)) return false;

        const mismatch = bootstrapWindowMismatch(snapshotData, base);
        if(mismatch){
            await this.haltOnDivergence(base, [mismatch],
                [source || this.primarySource()], 'bootstrap-since-block-mismatch');
            return false;
        }
        // Pin the durable verification floor to the locally requested boundary.
        const previousPosture = {
            base: this._bootstrapBase,
            verifiedTip: this._verifiedTip,
            persistedVerifiedTip: this._persistedVerifiedTip
        };
        const result = await this.withApplyLock(async () => {
            if(this.incrementalCatchUpBlocked(base)) return 'blocked';
            if(this.tracksVerifiedTip() && this._verifiedTip === undefined){
                await this.loadVerifiedTip();
                previousPosture.verifiedTip = this._verifiedTip;
                previousPosture.persistedVerifiedTip = this._persistedVerifiedTip;
            }
            if(this.incrementalCatchUpBlocked(base)) return 'blocked';
            this._bootstrapBase = base;
            try {
                await this.persistBootstrapBase(this._bootstrapBase, { rethrow: true });
            } catch(e){
                await this.restoreBootstrapWindowPosture(previousPosture);
                throw e;
            }
            if(this.incrementalCatchUpBlocked(base)){
                await this.restoreBootstrapWindowPosture(previousPosture);
                return 'blocked';
            }
            // The join block's hashes arrive verbatim (it has no predecessor here), so the
            // marker sits on it before the window lands; every block above it is walked.
            await this.adoptVerifiedTip(this._bootstrapBase, { strict: true });
            if(this.incrementalCatchUpBlocked(base)){
                await this.restoreBootstrapWindowPosture(previousPosture);
                return 'blocked';
            }
            await this.applier.applyIncrementalSnapshot(snapshotData);
            return true;
        });
        if(result === 'blocked') return result;
        if(typeof snapshotData.block_height === 'number'){
            this.lastAppliedBlock = snapshotData.block_height;
        }
        return true;
    }

    // Undo the base and marker a refused window already wrote. Every durable write must
    // land: a base or marker left at the refused window would set the verification floor
    // after a restart. A restore that cannot land escalates to a supervised restart,
    // whose empty-replica bootstrap rewrites both before any row applies.
    async restoreBootstrapWindowPosture(previous){
        try {
            await this.restoreBootstrapWindowBase(previous.base);
            if(this.tracksVerifiedTip()) await this.restoreBootstrapWindowMarker(previous);
        } catch(e){
            throw new BootstrapExhaustedError('Bootstrap-from-height refused for ' + this.chain + '/' +
                this.network + '/' + this.dbType + ' but its base or marker could not be restored: ' +
                (e && e.message ? e.message : e));
        }
    }

    async restoreBootstrapWindowBase(base){
        if(base === null || base === undefined){
            if(this.db && typeof this.db.deleteSyncState === 'function' &&
               await this.db.deleteSyncState(this.bootstrapBaseKey()) === false)
                throw new Error('bootstrap base delete failed');
        } else {
            await this.persistBootstrapBase(base, { rethrow: true });
        }
        this._bootstrapBase = base;
    }

    restoreBootstrapWindowMarker(previous){
        return this.queueMarkerWrite(async () => {
            if(this.db && typeof previous.persistedVerifiedTip === 'number' &&
               typeof this.db.setSyncState === 'function'){
                await this.db.setSyncState(this.verifiedTipKey(),
                    String(previous.persistedVerifiedTip), { rethrow: true });
            } else if(this.db && typeof this.db.deleteSyncState === 'function' &&
                      await this.db.deleteSyncState(this.verifiedTipKey()) === false){
                throw new Error('verified tip delete failed');
            }
            this._verifiedTip = previous.verifiedTip;
            this._persistedVerifiedTip = previous.persistedVerifiedTip;
        });
    }

    async verifyBootstrapTerminalBlock(){
        if(this.config['VERIFY_RECOMPUTE'] && typeof this.lastAppliedBlock === 'number' &&
           this.lastAppliedBlock > this._bootstrapBase){
            return await this.verifyRangeBoundary(this.lastAppliedBlock);
        }
        return false;
    }

    async reconcileBootstrapDecoder(source){
        // A truncated bootstrap never seeds dispensers, so after a FAILED reconcile the
        // table is still empty: leave it out of the count check rather than blame the snapshot.
        let reconciled = await this.reconcileDispensers(source) === true;
        await this.verifyDecoderCompleteness(source, this.lastAppliedBlock,
            reconciled ? undefined : new Set(['dispensers']), { requireSnapshotHeight: true });
    }

    logBootstrapFromHeightComplete(){
        getLogger().info('Bootstrap-from-height complete: ' + this.chain + '/' + this.network +
            ' replica holds [' + this._bootstrapBase + '..' + this.lastAppliedBlock + ']' +
            ' (truncated; pre-' + this._bootstrapBase + ' history and full-history aggregates unavailable)');
    }

    // Seed a truncated replica from a recent height instead of full history.
    // Both DB types live-follow from the immediate predecessor in the window.

    // The indexer join block has no predecessor, so recompute skips only that block.
    // Later blocks fold their committed predecessors and retain chained verification.
    async bootstrapFromHeight(depth, retryState){
        if(this._stopping) return 'stopped';
        const source = this.primarySource();
        if(!source) throw new Error('Bootstrap-from-height: no sync source');

        const { tip, base } = await this.discoverBootstrapRange(source, depth);
        if(this._stopping) return 'stopped';
        await this.fetchAndApplySchema(source);
        if(this._stopping) return 'stopped';
        if(this._halted) return false;
        await this.syncLookupTablesPaged(source);
        if(this._stopping) return 'stopped';

        const snapshotData = await this.fetchBootstrapWindow(source, base);
        if(this._stopping) return 'stopped';
        const applyResult = await this.applyBootstrapWindow(snapshotData, base, tip, source);
        if(applyResult !== true) return applyResult;
        if(retryState) retryState.committedSource = source;

        return this.finishBootstrapFromHeight(source);
    }

    async finishBootstrapFromHeight(source){
        // Re-page lookups so rows added during the window request exist locally.
        await this.syncLookupTablesPaged(source);
        await this.refreshTipHashes();

        // A recompute-verifying indexer walks every block of the window above the join;
        // any other client keeps the terminal-block check. A walk that holds leaves the
        // marker where it stopped, so the next trigger resumes it before advancing.
        if(this.tracksVerifiedTip()){
            if(await this.verifyUnverifiedTail() === 'halted') return true;
        } else if(await this.verifyBootstrapTerminalBlock()) return true;
        if(this.dbType === 'decoder'){
            await this.reconcileBootstrapDecoder(source);
        }

        this.logBootstrapFromHeightComplete();
        return true;
    }

    // Per-page row count for syncLookupTablesPaged. Bounded so no single request
    // approaches SNAPSHOT_MAX_CONTENT (the server clamps to its own ceiling too).
    lookupPageSize(){
        let n = parseInt(this.config['LOOKUP_PAGE_SIZE'], 10);
        if(isNaN(n) || n < 1) n = 50000;
        return Math.min(100000, n);
    }

    fetchLookupPage(source, table, afterId, pageSize, maxBlock){
        let url = source + '/snapshot-rows/' + this.dbType + '/' + this.chain + '/' +
            this.network + '/' + table + '?after_id=' + afterId + '&limit=' + pageSize;
        if(maxBlock != null) url += '&max_block=' + maxBlock;
        return axios.get(url, {
            headers: this.upstreamHeaders(),
            responseType: 'arraybuffer',
            timeout: 600000,
            decompress: true,
            maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
        });
    }

    parseLookupPage(response, source, table, expected){
        let jsonStr = decodeSnapshotBody(response.data,
            this.config['SNAPSHOT_MAX_CONTENT'], source);
        let page;
        try {
            page = JSON.parse(jsonStr.toString());
        } catch(parseErr){
            throw this.corruptSnapshotBodyError('Snapshot download truncated or corrupt from ' + source +
                ' (lookup page for ' + table + ' failed JSON.parse; likely a network interruption mid-transfer): ' +
                parseErr.message);
        }
        if(page.schema_version !== expected){
            throw new Error('Lookup page schema mismatch for ' + table + ': server=' +
                page.schema_version + ' client=' + expected);
        }
        return page;
    }

    applyLookupPage(table, rows, expected, repairing, guard){
        return this.withApplyLock(async () => {
            if(this._halted) return false;
            if(guard && guard.reorgGeneration !== this._reorgGeneration) return false;
            await this.applier.applyIncrementalSnapshot({
                schema_version: expected,
                tables: { [table]: rows }
            }, repairing ? { strictIgnoreCheck: true } : undefined);
            return true;
        });
    }

    advanceLookupCursor(table, page, afterId){
        let nextAfter = (typeof page.max_id === 'number') ? page.max_id : afterId;
        if(nextAfter <= afterId){
            getLogger().warn('Lookup paging for ' + table + ' made no progress past id ' +
                afterId + '; stopping');
            return null;
        }
        return nextAfter;
    }

    // Pages append-only lookup tables from their current high-water cursors.
    // A from-zero pass fills holes below a table's high-water mark. Tables that
    // reissue ids on a reorg are paged only up to the replica's applied tip, so the
    // replica never holds a row its own reorg rollback would not delete and reissue.
    async syncLookupTablesPaged(source, opts, guard){
        let tables = replicatedTables.getTopology(this.dbType).index || [];
        let pageSize = this.lookupPageSize();
        let expected = SCHEMA_VERSION[this.dbType];
        let fromZero = (opts && opts.fromZero) || null;
        for(let table of tables){
            let col = replicatedTables.lookupCursorColumn(table);
            let afterId = 0;
            let repairing = !!(fromZero && fromZero.has(table));
            let tip = (opts && Number.isInteger(opts.tip) && opts.tip >= 0)
                ? opts.tip : this.lastAppliedBlock;
            let maxBlock = (REISSUING_LOOKUPS.has(table) && Number.isInteger(tip) && tip >= 0) ? tip : null;
            if(repairing){
                getLogger().info('Lookup repair: paging ' + table + ' from id 0 to fill a hole ' +
                    'below the high-water mark (a cursor-seeded page cannot reach it).');
            } else {
                try {
                    let r = await this.db.getMaxColumnValue(table, col);
                    if(r && r[0] && r[0].m != null) afterId = Number(r[0].m);
                } catch(e){
                    afterId = 0;
                }
            }
            let pages = 0;
            while(true){
                if(this._halted) return false;
                let response;
                try {
                    response = await this.fetchLookupPage(source, table, afterId, pageSize, maxBlock);
                } catch(e){
                    if(this.isContentLengthOverflow(e)) e.lookupPageOverflow = { table, afterId, pageSize };
                    throw e;
                }
                let page = this.parseLookupPage(response, source, table, expected);
                let rows = page.rows || [];
                if(rows.length){
                    if(!await this.applyLookupPage(table, rows, expected, repairing, guard)) return false;
                }
                pages++;
                if(!page.has_more) break;
                let nextAfter = this.advanceLookupCursor(table, page, afterId);
                if(nextAfter == null) break;
                afterId = nextAfter;
            }
            if(pages > 1) getLogger().info('Lookup-sync ' + table + ': ' + pages + ' page(s) up to id ' + afterId);
        }
        return true;
    }

    // A catch-up pass passes its `attempted` set so a refusal that a peer can serve
    // rethrows into the pass's failover instead of holding the replica.
    async healTailLookupsBeforeWalk(source, committedTip, attempted){
        if(!this.tracksVerifiedTip() || this._truncatedDepth < 1 ||
           !Number.isInteger(committedTip) || committedTip < 0 || !source) return 'ok';
        try {
            if(this._verifiedTip === undefined) await this.loadVerifiedTip();
            if(Number.isInteger(this._verifiedTip) && this._verifiedTip >= committedTip) return 'ok';
            const guard = { reorgGeneration: this._reorgGeneration };
            const paged = await this.syncLookupTablesPaged(source, { tip: committedTip }, guard);
            return paged === false ? (this._halted ? 'halted' : 'moved') : 'ok';
        } catch(e){
            if(attempted && this.catchUpFailoverPeer(source, e, committedTip, attempted) !== null) throw e;
            if(this.isLookupPageOverflow(e)) await this.haltOnLookupPageTooLarge(source, e);
            else getLogger().warn(util.format('Lookup heal before verified-tail walk failed for ' +
                this.chain + '/' + this.network + '/' + this.dbType + '; holding the replica:', e));
            return 'held';
        }
    }

    // Serialize all replica-mutating operations (live block apply, incremental
    // catch-up apply, reorg rollback) so two write transactions never overlap on
    // the replica DB. The in-flight guard on catch-up only serializes
    // catch-up-vs-catch-up; this also covers catch-up-vs-live and live-vs-live
    // (multiple sources). Without it, a catch-up and a concurrent live block race
    // on the same rows (e.g. both INSERT the same block's sync_meta) and one
    // transaction blocks the other until innodb_lock_wait_timeout (~50s), stalling
    // recovery (observed as ER_LOCK_WAIT_TIMEOUT on sync_meta during a source-DB
    // outage recovery). Simple promise-chain mutex; a failing op still releases.
    async withApplyLock(fn){
        let prev = this._applyLock || Promise.resolve();
        let release;
        this._applyLock = new Promise(r => { release = r; });
        await prev.catch(() => {});
        try {
            return await fn();
        } finally {
            release();
        }
    }

    // Re-read lastHashes for the tip a snapshot apply just advanced us to.
    //
    // lastAppliedBlock and lastHashes are a PAIR and must describe the same block:
    // handleBlock's fork-at-head guards treat a re-delivery at blockIndex ===
    // lastAppliedBlock whose hashes differ from lastHashes as a lost 1-block reorg.
    // start(), applyBlockEvent and handleReorg all keep the pair in step; the three
    // snapshot-apply paths advanced only the height, leaving lastHashes on the
    // PRE-catch-up tip. The next delivery of the new tip (a second source serving the
    // same height, or a WS reconnect replaying it) then compared an honest block
    // against the wrong block's hashes and always mismatched, so the one log line that
    // means "a reorg event was lost" became routine noise plus a redundant catch-up
    // that 404s at since = tip+1.
    //
    // Call it AFTER any lookup re-page. A LEFT JOIN miss returns a row with null hash
    // fields, which the head guards treat as no evidence. An absent row or failed read
    // clears lastHashes because stale hashes from another block would make an honest
    // tip re-delivery look like a fork.
    async refreshTipHashes(){
        if(typeof this.lastAppliedBlock !== 'number') return;
        try {
            this.lastHashes = await this.db.getBlockHashRow(
                this.lastAppliedBlock, null, { rethrow: true });
        } catch(e){
            this.lastHashes = null;
            getLogger().warn('Could not refresh tip hashes at block ' + this.lastAppliedBlock +
                '; treating the tip hash as unresolved: ' + (e && e.message ? e.message : String(e)));
        }
    }

    strictPendingConfirmationHeights(){
        return Array.from(this._strictConfirmPending).concat(Array.from(this._strictReorgPending))
            .sort((a, b) => a - b);
    }

    incrementalCatchUpBlocked(sinceBlock){
        if(this._halted){
            getLogger().error('Refusing incremental catch-up since block ' + sinceBlock +
                '; client is HALTED on a consensus divergence at block ' + this._halted.blockIndex);
            return true;
        }
        if(this._strictConfirmPending.size > 0 || this._strictReorgPending.size > 0){
            let heights = this.strictPendingConfirmationHeights();
            getLogger().error('Refusing incremental catch-up since block ' + sinceBlock +
                '; HASH_CONFIRM_STRICT is on and block(s) ' + JSON.stringify(heights) +
                ' await cross-source confirmation. Single-source catch-up would bypass the strict gate; ' +
                'waiting for a second source to confirm over the live stream.');
            return true;
        }
        return false;
    }

    // Incremental catch-up.
    //
    // Serialize catch-ups against each other and resume from the committed DB tip.
    // A concurrent live apply can still advance that tip during the download, or
    // another path can halt or strict-gate the client, so the snapshot apply
    // re-checks both conditions under the shared apply lock.
    async incrementalCatchUp(sinceBlock, refreshCurrentTip){
        if(this._stopping) return;
        if(this.incrementalCatchUpBlocked(sinceBlock)) return;
        // Serialize catch-ups so two never apply overlapping ranges. A request that
        // arrives while one is in flight is not dropped: it sets a pending flag, and
        // the in-flight runner loops once more after it finishes. That closes any
        // residual gap (e.g. the source advanced mid-catch-up) without ever running
        // two catch-ups concurrently, so it fixes the duplication race AND avoids
        // leaving the replica a block short when triggers coalesce.
        if(this._catchUpInFlight){
            this._catchUpPending = true;
            return this._catchUpInFlight;
        }
        this._catchUpInFlight = (async () => {
            let keepGoing = true;
            while(keepGoing){
                this._catchUpPending = false;
                this._catchUpTipMoved = false;
                if(this._stopping || this.incrementalCatchUpBlocked(sinceBlock)) break;
                let before = this.lastAppliedBlock;
                await this.runIncrementalCatchUp(refreshCurrentTip);
                // Always make the first pass; re-run only if another trigger arrived
                // during this pass AND the pass actually advanced the tip AND we're
                // still live. The progress gate is essential: without it, a catch-up
                // that keeps failing (e.g. a 404 while the source is transiently behind
                // `since` during a reorg) under a flood of gap-detection status events
                // would re-set the pending flag every pass and spin forever. On no
                // progress we stop and let the next status/block event re-trigger a
                // fresh catch-up once the source has actually advanced. (`this.running`
                // gates only the re-run, not the initial pass; callers invoke catch-up
                // directly before start() sets running.)
                keepGoing = this._catchUpPending &&
                    (this.lastAppliedBlock !== before || this._catchUpTipMoved) &&
                    this.running && !this._stopping;
            }
        })().finally(() => { this._catchUpInFlight = null; });
        return this._catchUpInFlight;
    }

    async downloadIncrementalCatchUp(source, sinceBlock, omitLookupPaging){
        getLogger().info('Incremental catch-up from block ' + sinceBlock + '...');
        // Sync append-only lookups separately for bounded replicas so the block
        // snapshot stays below the content limit. The local maximum id acts as
        // the cursor, so this request transfers only lookup rows not held locally.

        // Keep lookup tables in the bundled snapshot for full-history replicas.
        // Their normal incremental window stays bounded without a separate paging
        // pass, preserving the single-request path for those chains.
        let skipLookups = this._truncatedDepth >= 1;
        if(skipLookups && !omitLookupPaging){
            await this.syncLookupTablesPaged(source);
        }

        // Tell a bounded source to omit the multi-million-row lookup tables after
        // paging them independently. Re-dumping those append-only tables on every
        // catch-up can exceed the configured response cap.
        let url = source + '/snapshot/' + this.dbType + '/' + this.chain + '/' + this.network + '/since/' + sinceBlock +
            (skipLookups ? '?skip_lookups=1' : '');

        // Request a binary response because sources may return a compressed payload.
        // Keep decompression enabled for transport encoding while retaining explicit
        // gzip handling for snapshot bodies delivered as raw buffers.
        let response = await axios.get(url, {
            headers: this.upstreamHeaders(),
            responseType: 'arraybuffer',
            timeout: 300000,
            decompress: true,
            maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
        });

        // Accept both plain JSON buffers and gzip-compressed buffers. A failed gzip
        // probe leaves the original bytes intact so the JSON parser can decide
        // whether the source returned a valid uncompressed snapshot.
        let jsonStr = decodeSnapshotBody(response.data,
            this.config['SNAPSHOT_MAX_CONTENT'], source);

        // Convert parse failures into a source-specific transfer error. A response
        // interrupted in transit often reaches this point as a syntactically
        // incomplete buffer rather than an axios transport exception.
        let snapshotData;
        try {
            snapshotData = JSON.parse(jsonStr.toString());
        } catch(parseErr){
            throw this.corruptSnapshotBodyError('Snapshot download truncated or corrupt from ' + source +
                ' (JSON.parse failed; likely a network interruption mid-transfer): ' + parseErr.message);
        }
        return { snapshotData, skipLookups, tipHashes: snapshotTipHeaders(response.headers) };
    }

    syncMetaRepairFloor(tip){
        if(!this.syncMetaWindowArmed()) return 0;
        const keep = parseInt(this.config['SYNC_META_RETENTION_BLOCKS'], 10);
        const height = Number(tip);
        if(!Number.isSafeInteger(height)) return 0;
        return Math.max(0, height - keep + 1);
    }

    async downloadSyncMetaRepairRows(source, startBlock, endBlock){
        let cursor = startBlock;
        let rows = [];
        let lastBlock = startBlock - 1;
        while(cursor <= endBlock){
            let url = source + '/transparency/indexer/' + encodeURIComponent(this.chain) + '/' +
                encodeURIComponent(this.network) + '/source?from=' + cursor + '&to=' + endBlock + '&limit=1000';
            let response = await axios.get(url, {
                headers: this.upstreamHeaders(),
                timeout: 300000,
                maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
            });
            let body = response && response.data;
            if(!body || !Array.isArray(body.rows))
                throw new Error('Malformed sync_meta repair page from ' + source);
            for(let row of body.rows){
                let block = Number(row && row.block_index);
                if(!Number.isSafeInteger(block) || block < cursor || block > endBlock || block <= lastBlock)
                    throw new Error('Malformed sync_meta repair row from ' + source);
                rows.push(row);
                lastBlock = block;
            }
            if(body.next_cursor === null || body.next_cursor === undefined) break;
            let next = Number(body.next_cursor);
            if(!Number.isSafeInteger(next) || next <= cursor || next > endBlock)
                throw new Error('Malformed sync_meta repair cursor from ' + source);
            cursor = next;
        }
        return rows;
    }

    // Key the durable list of sync_meta ranges whose epoch root committed before their rows
    // were replaced; a later pass cannot rediscover them from the roots.
    syncMetaRepairPendingKey(){ return 'sync_meta_repair_pending:' + this.dbType; }

    async loadSyncMetaRepairPending(){
        if(!this.db || typeof this.db.getSyncState !== 'function') return [];
        const raw = await this.db.getSyncState(this.syncMetaRepairPendingKey(), { rethrow: true });
        if(raw === null || raw === undefined) return [];
        let parsed = null;
        try { parsed = JSON.parse(raw); } catch(e){ parsed = null; }
        if(!Array.isArray(parsed)) throw new Error('Unreadable ' + this.syncMetaRepairPendingKey() + ' record');
        return parsed.filter(r => r && Number.isSafeInteger(r.start_block) && Number.isSafeInteger(r.end_block) &&
            r.start_block >= 0 && r.end_block >= r.start_block)
            .map(r => ({ start_block: r.start_block, end_block: r.end_block }));
    }

    async saveSyncMetaRepairPending(ranges){
        if(!this.db || typeof this.db.setSyncState !== 'function') return;
        if(!ranges.length){
            if(typeof this.db.deleteSyncState === 'function')
                await this.db.deleteSyncState(this.syncMetaRepairPendingKey());
            return;
        }
        if(await this.db.setSyncState(this.syncMetaRepairPendingKey(), JSON.stringify(ranges), { rethrow: true }) === false)
            throw new Error('sync_meta repair pending record write failed');
    }

    // Stop the pass on a halt ('blocked'); defer the write but continue the pass on a strict hold.
    syncMetaRepairGate(tip){
        if(!this.incrementalCatchUpBlocked(tip)) return null;
        return this._halted ? 'blocked' : true;
    }

    // Merge new epoch ranges into the durable pending list; runs under the apply lock so the
    // write never joins, or rolls back with, an apply transaction.
    async recordSyncMetaRepairPending(changedEpochs, floor){
        let fresh = [];
        for(let epoch of (changedEpochs || [])){
            let startBlock = Math.max(Number(epoch.start_block), floor);
            let endBlock = Number(epoch.end_block);
            if(!Number.isSafeInteger(startBlock) || !Number.isSafeInteger(endBlock) || endBlock < startBlock)
                continue;
            fresh.push({ start_block: startBlock, end_block: endBlock });
        }
        let stored = await this.loadSyncMetaRepairPending();
        let pending = [];
        for(let range of stored.concat(fresh)){
            let startBlock = Math.max(range.start_block, floor);
            if(range.end_block < startBlock) continue;
            if(!pending.some(p => p.start_block === startBlock && p.end_block === range.end_block))
                pending.push({ start_block: startBlock, end_block: range.end_block });
        }
        if(pending.length !== stored.length || fresh.length) await this.saveSyncMetaRepairPending(pending);
        return pending;
    }

    async repairChangedSyncMeta(source, changedEpochs, tip, reorgGeneration){
        if(this.dbType !== 'indexer') return true;
        let floor = this.syncMetaRepairFloor(tip);
        // Record new ranges before any download so a halt or stop cannot drop them.
        let pending = await this.withApplyLock(() => this.recordSyncMetaRepairPending(changedEpochs, floor));
        let due = pending.filter(r => r.end_block <= Number(tip));
        if(due.length === 0) return true;
        let gate = this.syncMetaRepairGate(tip);
        if(gate) return gate;
        let repairs = [];
        for(let range of due){
            repairs.push({
                startBlock: range.start_block,
                endBlock: range.end_block,
                rows: await this.downloadSyncMetaRepairRows(source, range.start_block, range.end_block)
            });
        }
        return await this.withApplyLock(async () => {
            if(reorgGeneration !== this._reorgGeneration) return false;
            for(let repair of repairs){
                // Re-check per range: a halt or strict hold raised during the download wins.
                gate = this.syncMetaRepairGate(tip);
                if(gate) return gate;
                await this.applier.replaceSyncMetaRange(repair.startBlock, repair.endBlock, repair.rows);
                pending = pending.filter(p => p.start_block !== repair.startBlock || p.end_block !== repair.endBlock);
                await this.saveSyncMetaRepairPending(pending);
            }
            return true;
        });
    }

    async repairChangedSyncMetaAfterCatchUp(source, applyResult, tip){
        if(!applyResult || applyResult.status !== 'applied') return false;
        let repaired = await this.repairChangedSyncMeta(
            source, applyResult.changedMerkleEpochs, tip, applyResult.reorgGeneration);
        // Stop the pass without queuing a re-run; a blocked repair stays durably pending.
        if(repaired === 'blocked') return true;
        if(repaired) return false;
        this._catchUpPending = true;
        this._catchUpTipMoved = true;
        return true;
    }

    applyIncrementalCatchUpUnderLock(snapshotData, sinceBlock, dbTip, applySnapshot,
            expectedReorgGeneration){
        return this.withApplyLock(async () => {
            if(this.incrementalCatchUpBlocked(sinceBlock)) return 'blocked';
            let currentTip = await this.db.getLastBlock(null, { rethrow: true });
            // The tip read yields while the lock is held. Re-check immediately before
            // starting the apply so a halt or strict hold raised during that read wins.
            if(this.incrementalCatchUpBlocked(sinceBlock)) return 'blocked';
            // A redelivered tip block can start its post-commit checks without moving
            // the tip, so the pass-level hold cannot see it; nothing applies above it.
            if(this.liveVerifyPendingAtOrBelow(currentTip)) return 'pending';
            if(expectedReorgGeneration !== undefined &&
                    expectedReorgGeneration !== this._reorgGeneration){
                getLogger().info('Skipping incremental catch-up from block ' + sinceBlock +
                    ': reorg generation moved during download');
                return 'moved';
            }
            if(currentTip === dbTip){
                const apply = applySnapshot || (data => this.applier.applyIncrementalSnapshot(data));
                const applied = await apply(snapshotData);
                return { status: 'applied', reorgGeneration: this._reorgGeneration,
                    changedMerkleEpochs: applied && applied.changedMerkleEpochs };
            }
            getLogger().info('Skipping incremental catch-up from block ' + sinceBlock +
                ': committed tip moved from ' + dbTip + ' to ' + currentTip + ' during download');
            return 'moved';
        });
    }

    // Re-page lookup rows and advance the in-memory cursor after a catch-up apply.
    // Returns true when a reorg moved the generation, so the pass must stop and retry.
    async repageAndFinalizeCatchUp(source, snapshotData, skipLookups, applyResult){
        // Fill lookup rows created while the source prepared the block snapshot.
        // The first paging pass ends at high-water T1 while the snapshot may observe
        // a later source tip T2, so referenced rows can exist in the interval.

        // Run this second pass before hash refresh and boundary verification, capped at
        // the window already committed under the apply lock. Missing index rows can make
        // the local block-hash lookup null, which would otherwise skip the range audit.
        if(skipLookups){
            const rePageOpts = (typeof snapshotData.block_height === 'number')
                ? { tip: snapshotData.block_height } : undefined;
            const guard = { reorgGeneration: applyResult.reorgGeneration };
            if(await this.syncLookupTablesPaged(source, rePageOpts, guard) === false){
                this._catchUpPending = true;
                this._catchUpTipMoved = true;
                return true;
            }
        }
        if(typeof snapshotData.block_height === 'number'){
            const finalized = await this.withApplyLock(async () => {
                if(applyResult.reorgGeneration !== this._reorgGeneration) return false;
                this.lastAppliedBlock = snapshotData.block_height;
                return true;
            });
            if(!finalized){
                this._catchUpPending = true;
                this._catchUpTipMoved = true;
                return true;
            }
        }
        return false;
    }

    async applyIncrementalCatchUpSnapshot(source, snapshotData, sinceBlock, dbTip, skipLookups){
        if(this.incrementalCatchUpBlocked(sinceBlock)) return true;

        // Refuse a range whose tip crosses the active platform-train boundary.
        // The whole window lands in one transaction, so no part of a crossing
        // window may apply before the activation gate completes.
        if(await this.checkTrainActivation(
                (typeof snapshotData.block_height === 'number') ? snapshotData.block_height : sinceBlock))
            return true;

        // Rewind a decoder tip when the downloaded range does not build on it.
        // This handles a reorg that occurs while the client is disconnected and
        // therefore cannot arrive through the live block event stream.
        if(await this.rewindIfCatchUpForked(snapshotData, sinceBlock, dbTip, skipLookups ? source : null)) return true;

        // Confirm the downloaded range still starts above committed data while no
        // live writer can advance the tip, then apply it under the same lock.
        let applyResult = await this.applyIncrementalCatchUpUnderLock(snapshotData, sinceBlock, dbTip);
        if(applyResult === 'blocked') return true;
        if(applyResult === 'pending'){
            await this.holdCatchUpForLiveVerify(dbTip);
            return true;
        }
        if(applyResult === 'moved'){
            this._catchUpPending = true;
            this._catchUpTipMoved = true;
            return true;
        }

        // Clear duplicate-key attribution after a successful apply. The in-memory cursor
        // advances below, after the lookup re-page, and only when the source supplies a
        // numeric terminal height, keeping live-event gap checks aligned with the database.
        this._upsertDupKeyTarget = null;

        const repairTip = (typeof snapshotData.block_height === 'number')
            ? snapshotData.block_height : dbTip;
        if(await this.repairChangedSyncMetaAfterCatchUp(source, applyResult, repairTip)) return true;

        if(await this.repageAndFinalizeCatchUp(source, snapshotData, skipLookups, applyResult)) return true;

        // Keep the cached hashes at the applied height before live events read them.
        // Refresh only after the lookup re-page so every hash input referenced by the
        // newly applied range is locally available.
        await this.refreshTipHashes();
        return false;
    }

    // Verify a catch-up range after it applies. The range lands in one transaction with
    // no per-block recompute, so every block of it recomputes here, from the join to the
    // terminal. Returns true when the pass must stop (halted, or held unverified).
    async verifyIncrementalCatchUpRange(snapshotData, sinceBlock, source){
        // Derive the join from this replica's committed tip rather than trusting the
        // source echo. Recomputing the join is what detects a range joined onto a
        // locally orphaned predecessor after a disconnected reorg.
        let joinBlock = sinceBlock;

        // Reject a source that shifts the audited range boundary. Omitting the echo
        // still audits the local boundary, while an explicit disagreement indicates
        // a buggy source or an attempt to move the check inside the served range.
        if(typeof snapshotData.since_block === 'number' && snapshotData.since_block !== sinceBlock){
            await this.haltOnDivergence(joinBlock,
                [{ field: 'since_block', a: sinceBlock, b: snapshotData.since_block }],
                [source], 'catchup-since-block-mismatch');
            return true;
        }

        // Recompute every block from the last verified one through the applied terminal,
        // in ascending order. A terminal recompute alone proves only that the committed
        // hashes chain: each block's committed hashes fold the committed hash of the
        // block below, so rows that disagree with their own committed hash inside the
        // range would pass it. Recomputing each block against its own rows catches that,
        // and the join recompute (it folds the committed predecessor) still catches an
        // orphan stitch. Any failure records the durable halt.
        return await this.verifyUnverifiedTail() !== 'ok';
    }

    async verifyIncrementalCatchUpDecoder(source){
        // Reconcile dispensers on the configured cadence because this table cannot
        // converge through the block stream or append-only lookup paging. Its bounded
        // purge depth keeps the periodic atomic replacement affordable.
        let reconciled = this.shouldReconcileDispensers(Date.now()) &&
            await this.reconcileDispensers(source) === true;

        // Check dispensers only after a SUCCESSFUL reconciliation to avoid interim drift
        // reports: a failed one leaves the drifted table in place and is logged on its own.
        // Other decoder tables converge through streamed blocks or full dumps and
        // remain part of every completeness check.
        await this.verifyDecoderCompleteness(source, this.lastAppliedBlock,
            reconciled ? null : new Set(['dispensers']));
    }

    async handleCatchUpContentLengthOverflow(source, sinceBlock, error, dbTip, attempted){
        if(this._truncatedDepth >= 1){
            if(this.incrementalCatchUpBlocked(sinceBlock)) return;
            let freshTip;
            try {
                freshTip = await this.db.getLastBlock(null, { rethrow: true });
            } catch(tipError){
                getLogger().error(util.format('Catch-up size fallback could not re-read the committed tip; halting:',
                    tipError));
                await this.haltOnCatchUpTooLarge(source, sinceBlock,
                    Number.isInteger(dbTip) ? dbTip : 0, error, attempted);
                return;
            }
            if(freshTip !== null){
                await this.haltOnCatchUpTooLarge(source, sinceBlock, freshTip, error, attempted);
                return;
            }
            getLogger().warn('Incremental catch-up payload too large at sinceBlock ' + sinceBlock +
                '; falling back to bounded height bootstrap (SYNC_BOOTSTRAP_DEPTH=' +
                this._truncatedDepth + ', truncated replica).');
            await this.bootstrapFromHeightRetry(this._truncatedDepth);
            return;
        }
        if(this.incrementalCatchUpBlocked(sinceBlock)) return;
        getLogger().warn('Incremental catch-up payload too large at sinceBlock ' + sinceBlock +
            '; falling back to full bootstrap.');
        await this.bootstrapFromSnapshot();
    }

    async handleIncrementalCatchUpFailure(source, sinceBlock, error, dbTip, refreshCurrentTip, attempted){
        // Separate response-cap failures from ordinary transport and apply failures.
        // A deeply lagged replica cannot reduce an already oversized catch-up window
        // by retrying the identical request.
        if(this.isLookupPageOverflow(error)){
            if(await this.failOverCatchUp(source, sinceBlock, error, dbTip,
                refreshCurrentTip, attempted)) return;
            if(this.incrementalCatchUpBlocked(sinceBlock)) return;
            await this.haltOnLookupPageTooLarge(source, error);
            return;
        }
        if(this.isContentLengthOverflow(error)){
            if(await this.failOverCatchUp(source, sinceBlock, error, dbTip,
                refreshCurrentTip, attempted)) return;
            return this.handleCatchUpContentLengthOverflow(source, sinceBlock, error, dbTip, attempted);
        }

        // A source that refuses the pass must not hold back a replica that a peer
        // reports it can advance.
        if(await this.failOverCatchUp(source, sinceBlock, error, dbTip, refreshCurrentTip, attempted)) return;

        // A 404 means the queried source holds no rows at or past this height: the replica
        // is current or that source is behind. It logs one warn line instead of an error
        // and skips duplicate-key and schema recovery.
        if(error && error.response && error.response.status === 404){
            this.logCatchUpNotFound(source, sinceBlock, dbTip);
            return;
        }

        // Attribute duplicate-key failures before attempting schema recovery. The
        // duplicate-key path may halt or classify the source and therefore owns the
        // failure when it recognizes one.
        getLogger().error(util.format('Incremental catch-up failed:', error));
        if(await this.noteUpsertDuplicateKey(source, error)) return;

        // Retry once after a schema repair; the repair debounce bounds recursion.
        // A second schema-shaped failure inside that window falls through instead of
        // nesting another catch-up attempt.
        if(await this.healSchemaIfStale(error)){
            if(this.incrementalCatchUpBlocked(sinceBlock)) return;
            return this.runIncrementalCatchUp();
        }
    }

    // Names the highest tip another active source has reported above the committed tip,
    // since the line must not call the replica current when a peer reports otherwise.
    // Failover has already tried every such peer by the time this runs, so the line
    // states what was observed and sets no state.
    logCatchUpNotFound(source, sinceBlock, dbTip){
        let ahead = null;
        for(const i of this.activeSourceIndices()){
            const tip = this._sourceLastReportedTip.get(i);
            if(this.sources[i] === source || typeof tip !== 'number' || dbTip === null || tip <= dbTip) continue;
            if(ahead === null || tip > ahead.tip) ahead = { source: this.sources[i], tip };
        }
        if(ahead === null){
            getLogger().warn('Incremental catch-up from block ' + sinceBlock +
                ' found nothing newer on ' + source + ' (404); replica is current or source is behind.');
            return;
        }
        getLogger().warn('Incremental catch-up from block ' + sinceBlock + ' found nothing newer on ' +
            source + ' (404) while ' + ahead.source + ' reports tip ' + ahead.tip + ' above the committed tip ' +
            dbTip + '; every active source reporting a higher tip refused this pass.');
    }

    // A post-commit verification failure deliberately leaves the in-memory cursor
    // behind the stored tip. Once the tail verifies, restore the cursor/hash pair
    // before any catch-up consumer uses it. `guard` carries the row and reorg
    // generations read before the tip, so a replacement that completed after that
    // read voids the resync. A recompute replica also needs its marker at the tip,
    // and no live block at or below the tip may still be awaiting its post-commit
    // checks, since none of the guards above move while those checks run.
    // 'pending' (a live check in flight) leaves the cursor and stops the pass until the
    // check settles. 'held' (marker below the tip) and 'unresolved' (no hash row yet)
    // leave the cursor where it was and let the pass continue as it would without the
    // resync.
    async syncCursorToCommittedTip(dbTip, guard){
        const behind = () => dbTip !== null && typeof this.lastAppliedBlock === 'number' &&
            this.lastAppliedBlock < dbTip;
        if(!behind()) return 'unchanged';
        const oldCursor = this.lastAppliedBlock;
        const changed = () => this._halted || this.rowsChangedSince(guard.rowGeneration) ||
            this._reorgGeneration !== guard.reorgGeneration;
        const unverified = () => this.liveVerifyPendingAtOrBelow(dbTip) ? 'pending'
            : (this.tracksVerifiedTip() && this._verifiedTip !== dbTip) ? 'held' : null;
        const result = await this.withApplyLock(async () => {
            if(changed()) return 'moved';
            const currentTip = await this.db.getLastBlock(null, { rethrow: true });
            if(currentTip !== dbTip || changed()) return 'moved';
            if(!behind()) return 'unchanged';
            if(unverified()) return unverified();
            const row = await this.db.getBlockHashRow(dbTip, null, { rethrow: true });
            if(row === null) return 'unresolved';
            if(changed()) return 'moved';
            if(unverified()) return unverified();
            this.lastAppliedBlock = dbTip;
            this.lastHashes = row;
            return 'resynced';
        });
        if(result === 'resynced'){
            getLogger().warn('Resynced applied cursor from ' + oldCursor +
                ' to verified committed tip ' + dbTip + ' before catch-up');
            this.scheduleHeartbeat();
        } else if(result === 'held' || result === 'unresolved' || result === 'pending'){
            const why = result === 'unresolved' ? 'tip hash row is unresolved'
                : result === 'pending' ? 'a live block\'s post-commit checks are pending'
                    : 'verified marker is at ' + this._verifiedTip;
            getLogger().warn('Applied cursor ' + oldCursor + ' stays below committed tip ' + dbTip + ': ' + why);
        }
        return result;
    }

    // Resume from the committed tip only once every block up to it is verified.
    // A block committed and never verified (a recompute that errored, a process
    // stopped mid-verification, a cleared halt) recomputes here first, so the
    // range below cannot bury it. Returns false when the pass must stop.
    async prepareCatchUpFromTip(dbTip, sinceBlock, cursorGuard, source, attempted){
        if(dbTip === null){
            this.startVerifiedTipBelow(sinceBlock);
            return true;
        }
        const healed = await this.healTailLookupsBeforeWalk(source || this.primarySource(), dbTip,
            attempted || new Set());
        if(healed !== 'ok'){
            if(healed === 'moved'){
                this._catchUpPending = true;
                this._catchUpTipMoved = true;
            }
            return false;
        }
        if(await this.verifyUnverifiedTail() !== 'ok') return false;
        // A live block at or below the tip still running its post-commit checks reads
        // the stored tip's state; a range applied above it now would change that state
        // under the check, so the pass waits and re-runs instead of downloading.
        const cursor = this.liveVerifyPendingAtOrBelow(dbTip) ? 'pending'
            : await this.syncCursorToCommittedTip(dbTip, cursorGuard);
        if(cursor === 'pending'){
            await this.holdCatchUpForLiveVerify(dbTip);
            return false;
        }
        if(cursor !== 'moved') return true;
        // A live apply, row removal or reorg changed the tip after it was read, so the
        // pass re-runs on fresh reads instead of downloading from a stale bound.
        this._catchUpPending = true;
        this._catchUpTipMoved = true;
        return false;
    }

    // Wait, outside the apply lock, for the live checks at or below `height` to settle,
    // then queue one more pass on fresh reads. A check that halted stops that pass
    // through incrementalCatchUpBlocked; one that dropped its verdict leaves the block
    // to the next pass's tail walk.
    async holdCatchUpForLiveVerify(height){
        getLogger().info('Catch-up of ' + this.replicaLabel() + ' from committed tip ' + height +
            ' waits for a live block\'s post-commit checks before it applies anything above it');
        await this.waitForLiveVerifyAtOrBelow(height);
        this._catchUpPending = true;
        this._catchUpTipMoved = true;
    }

    // markets is a display aggregate no consensus check reads, so its equal-tip refresh
    // never fails the pass: a failed read or upsert (its own transaction, rolled back)
    // logs and waits for the next pass. Through the catch-up failure path, a repeated
    // duplicate key would durably halt the replica and stop block application.
    async equalTipChangedMarkets(rows){
        try {
            return await this.applier.findChangedMarkets(rows);
        } catch(e){
            getLogger().warn(util.format('Equal-tip markets read failed; retrying on the next refresh:', e));
            return [];
        }
    }

    async applyEqualTipMarkets(schemaVersion, changedRows, dumpRows, tip){
        try {
            await this.applier.applyMarketsRefresh(schemaVersion, changedRows, dumpRows, tip);
        } catch(e){
            getLogger().warn(util.format('Equal-tip markets refresh failed; retrying on the next refresh:', e));
        }
    }

    async equalTipSourceVerdict(snapshotData, tipHashes, dbTip){
        if(this.dbType !== 'indexer') return 'match';
        const source = tipHashes || {};
        if(source.block_height !== null && source.block_height !== undefined &&
                (!/^\d+$/.test(source.block_height) || Number(source.block_height) !== dbTip))
            return 'mismatch';
        const fields = ['ledger_hash', 'actions_hash', 'contract_hash'];
        if(fields.some(field => source[field] === null || source[field] === undefined)) return 'unresolved';
        const local = await this.db.getBlockHashRow(dbTip, null, { rethrow: true });
        if(!local) return 'unresolved';
        if(fields.some(field => local[field] != null && String(local[field]) !== source[field]))
            return 'mismatch';
        if(fields.some(field => local[field] === null || local[field] === undefined)) return 'unresolved';
        const blocks = snapshotData && snapshotData.tables && snapshotData.tables.blocks;
        const sourceBlock = Array.isArray(blocks)
            ? blocks.find(row => row && Number(row.block_index) === dbTip) : null;
        if(sourceBlock && sourceBlock.block_time != null){
            if(local.block_time == null) return 'unresolved';
            if(String(sourceBlock.block_time) !== String(local.block_time)) return 'mismatch';
        }
        return 'match';
    }

    async downloadIncrementalCatchUpPass(source, sinceBlock, dbTip, refreshCurrentTip,
            reorgGeneration = this._reorgGeneration){
        let { snapshotData, skipLookups, tipHashes } = await this.downloadIncrementalCatchUp(
            source, sinceBlock, refreshCurrentTip);
        if(refreshCurrentTip && snapshotData.block_height === dbTip){
            const tables = snapshotData.tables || {};
            const epochRows = Array.isArray(tables.merkle_epochs) ? tables.merkle_epochs : [];
            const hasPubkeyDump = this.dbType === 'indexer' && Array.isArray(tables.pubkeys);
            const checkTip = this.dbType === 'indexer' && (hasPubkeyDump || epochRows.length > 0);
            const tipVerdict = checkTip
                ? await this.equalTipSourceVerdict(snapshotData, tipHashes, dbTip) : 'unresolved';
            if(tipVerdict !== 'match' && (hasPubkeyDump || tipVerdict === 'mismatch'))
                getLogger().warn('Skipping equal-tip fork-sensitive refresh from ' + source +
                    ' at block ' + dbTip + ': source tip is ' + tipVerdict);
            const pubkeyRows = hasPubkeyDump && tipVerdict === 'match'
                ? await this.applier.findMissingPubkeys(tables.pubkeys) : [];
            const refreshEpochRows = tipVerdict === 'mismatch' ? [] : epochRows;
            // markets rides no per-block channel, so a replica that keeps pace with the
            // source would otherwise hold the rows of its last real catch-up forever.
            const marketRows = this.dbType === 'indexer' && Array.isArray(tables.markets) ? tables.markets : [];
            const changedMarkets = await this.equalTipChangedMarkets(marketRows);
            if(refreshEpochRows.length === 0 && pubkeyRows.length === 0 && changedMarkets.length === 0) return null;
            const refreshData = { schema_version: snapshotData.schema_version };
            const applyResult = await this.applyIncrementalCatchUpUnderLock(
                refreshData,
                dbTip,
                dbTip,
                async data => {
                    if(pubkeyRows.length)
                        await this.applier.applyPubkeyRefresh(data.schema_version, pubkeyRows);
                    if(changedMarkets.length)
                        await this.applyEqualTipMarkets(data.schema_version, changedMarkets, marketRows, dbTip);
                    const epochResult = refreshEpochRows.length
                        ? await this.applier.applyMerkleEpochsRefresh(data.schema_version, refreshEpochRows)
                        : { changedMerkleEpochs: [] };
                    return epochResult;
                },
                reorgGeneration
            );
            await this.repairChangedSyncMetaAfterCatchUp(source, applyResult, dbTip);
            return null;
        }
        if(refreshCurrentTip){
            sinceBlock = dbTip + 1;
            ({ snapshotData, skipLookups, tipHashes } = await this.downloadIncrementalCatchUp(source, sinceBlock));
        }
        return { snapshotData, skipLookups, sinceBlock };
    }

    async runIncrementalCatchUp(refreshCurrentTip, sourceOverride, attempted){
        // Use one source (preferred, or the failover peer) for the whole pass so download,
        // recovery, and verification share one upstream. No source: later triggers retry.
        let source = sourceOverride || this.primarySource();
        if(!source) return;

        // Keep the resume values outside the try body because failure handling reports
        // the attempted boundary even when reading the database tip itself fails.
        let dbTip = null;
        let sinceBlock = 0;
        try {
            // Rethrow tip-read faults so recovery handles them instead of resuming at one.
            // The database helper normally logs and returns an empty result, which is
            // indistinguishable here from a genuinely empty replica.

            // Read the committed tip again instead of trusting the in-memory cursor.
            // A lagging cursor could request already applied rows and collide with
            // ledger tables that accept plain inserts rather than ignores or upserts.

            // Keep this read inside the recovery boundary so transient query faults
            // abort the pass and schema faults reach the debounced repair path. WebSocket
            // event callers do not catch a rejection escaping the in-flight runner.
            const cursorGuard = { rowGeneration: this.rowGeneration(), reorgGeneration: this._reorgGeneration };
            dbTip = await this.db.getLastBlock(null, { rethrow: true });
            sinceBlock = refreshCurrentTip && dbTip !== null ? dbTip : (dbTip === null ? 0 : dbTip) + 1;

            if(!(await this.prepareCatchUpFromTip(dbTip, sinceBlock, cursorGuard, source, attempted))) return;

            // A periodic live refresh includes the committed tip so its full-dump epoch
            // rows can converge; ordinary catch-up keeps the inclusive boundary above it.
            const downloaded = await this.downloadIncrementalCatchUpPass(
                source, sinceBlock, dbTip, refreshCurrentTip, cursorGuard.reorgGeneration);
            if(!downloaded) return;
            const { snapshotData, skipLookups } = downloaded;
            sinceBlock = downloaded.sinceBlock;

            // Stop immediately when activation or fork handling consumes the pass.
            // Both checks occur before any later verification or decoder reconciliation.
            if(await this.applyIncrementalCatchUpSnapshot(
                    source, snapshotData, sinceBlock, dbTip, skipLookups)) return;

            // Gate consensus recomputation to indexers that explicitly enable it.
            // Range verification can durably halt the replica or hold it unverified, so
            // its true result prevents all remaining work in this pass.
            if(this.dbType === 'indexer' && this.config['VERIFY_RECOMPUTE']){
                if(await this.verifyIncrementalCatchUpRange(snapshotData, sinceBlock, source)) return;
            }
            await this.anchorCheckpointAfterCatchUp();

            // Run decoder completeness work only after snapshot application and any
            // indexer-only range audit. The database type makes these paths exclusive.
            if(this.dbType === 'decoder') await this.verifyIncrementalCatchUpDecoder(source);
        } catch(error){
            // Await recovery through the returned promise so fallback bootstraps and a
            // possible schema-heal retry retain their original completion semantics.
            return this.handleIncrementalCatchUpFailure(source, sinceBlock, error, dbTip, refreshCurrentTip, attempted);
        }
    }

    // Verify local block hashes against a remote source.
    // Indexer-only: decoder DB has no synthetic chain-of-state hashes to compare.
    // Returns a verdict string the bootstrap quorum loop counts:
    //   'agree'      confirmed same-height hash match against this source
    //   'diverge'    same-height mismatch under HALT_ON_DIVERGENCE=false (log-only)
    //   'halted'     divergence halted the replica (caller must stop)
    //   'skew'       tip skew; no same-height comparison was possible
    //   'unresolved' local committed hash lookup has a null consensus field; never counted
    //                toward quorum, and the advisory count and content checks still run
    //   'unreachable' transport fault reaching the source
    //   'unverified' hashes agreed but the local recompute errored; not counted toward quorum
    //   'skip'       not applicable (decoder, or no local hash row)
    async verifySourceRecompute(source, blockHeight, localHashes, verdict){
        if(!this.config['VERIFY_RECOMPUTE']) return verdict;
        let recomputeMismatches = null;
        try {
            recomputeMismatches = await this.verifyRecompute(
                { block_index: blockHeight }, blockHashFields(localHashes),
                { recordUnverified: true, holdTip: true });
        } catch(e){
            getLogger().error(util.format('Local recompute errored at block %s, so %s is not counted as verified for the bootstrap tip:',
                blockHeight, source, e.message));
            if(verdict === 'agree') verdict = 'unverified';
        }
        if(!recomputeMismatches) return verdict;
        await this.haltOnDivergence(blockHeight, recomputeMismatches, [source], 'local-recompute-divergence');
        return 'halted';
    }

    async verifyAgainstSource(source, blockHeight){
        if(this.dbType !== 'indexer') return 'skip';
        let verdict = 'skip';
        try {
            let url = source + '/status/' + this.dbType + '/' + this.chain + '/' + this.network;
            let response = await axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
            let remoteStatus = response.data;
            let localHashes = await this.db.getBlockHashRow(blockHeight);
            if(!localHashes) return 'skip';
            let comparison = compareSourceBlockHashes(this, source, blockHeight, remoteStatus, localHashes);
            verdict = comparison.verdict;
            // An unresolved local hash is no evidence of a fork, so it neither halts nor
            // recomputes against the null; the count, index-map and content checks below
            // still run because a lookup gap is exactly what their shortfalls expose.
            if(verdict !== 'unresolved'){
                if(comparison.verdict === 'diverge' && this.config['HALT_ON_DIVERGENCE']){
                    await this.haltOnDivergence(blockHeight, comparison.mismatches,
                        [source], 'cross-source-divergence');
                    return 'halted';
                }
                verdict = await this.verifySourceRecompute(source, blockHeight, localHashes, verdict);
                if(verdict === 'halted') return verdict;
            }
            // Compare counts only when the source read them at this height; otherwise log the
            // skip and report neither a shortfall nor a pass for counts taken elsewhere.
            let countMismatches = [];
            let unread = new Set();
            if(this.remoteCountsAtHeight(remoteStatus, blockHeight)){
                countMismatches = await this.verifyTableCounts(remoteStatus.table_counts, undefined,
                    { remoteHeight: this.remoteTableCountsHeight(remoteStatus), localHeight: blockHeight, unread });
                reportTableCountResults(source, blockHeight, remoteStatus, countMismatches, unread);
            } else if(remoteStatus.table_counts){
                getLogger().info('Table-count check against ' + source + ' skipped: source counts read at ' +
                    this.remoteTableCountsHeight(remoteStatus) + ', replica at ' + blockHeight);
            }
            if(shouldCompareIndexMap(this, blockHeight, remoteStatus, countMismatches)){
                try {
                    let localChecksum = await this.blockHasher.computeIndexMapChecksum(blockHeight);
                    if(reportIndexMapResult(this, source, blockHeight, localChecksum,
                        remoteStatus.index_map_checksum)){
                        await this.recordIndexMapMismatch(blockHeight);
                    }
                } catch(e){
                    getLogger().error(util.format('Index-map parity check errored at block ' + blockHeight +
                        ' (advisory, ignoring):', e.message));
                }
            }
            await this.verifyTableContentParity(source, blockHeight, remoteStatus);
            await this.verifyTokenFoldParity(source, blockHeight, remoteStatus);
            return verdict;
        } catch(e){
            getLogger().error(util.format('Hash verification failed against ' + source + ':', e));
            return 'unreachable';
        }
    }

    // Durably count advisory index-map parity mismatches (best-effort health signal,
    // NOT a consensus gate). Never throws. Stores a running count and the last
    // divergent block under dbType-namespaced sync-state keys, so an operator / the
    // dashboard can see id-map content divergence accumulating without a halt.
    async recordIndexMapMismatch(blockIndex){
        try {
            if(!this.db || typeof this.db.setSyncState !== 'function') return;
            let countKey = 'index_map_mismatch_count:' + this.dbType;
            let cur = (typeof this.db.getSyncState === 'function') ? await this.db.getSyncState(countKey) : null;
            let n = (cur != null && Number.isFinite(Number(cur))) ? Number(cur) + 1 : 1;
            await this.db.setSyncState(countKey, String(n));
            await this.db.setSyncState('index_map_mismatch_last_block:' + this.dbType, String(blockIndex));
        } catch(e){
            // advisory; swallow
        }
    }

    // Advisory per-table CONTENT parity (NON-consensus; never halts).
    //
    // The index-map check proves the id->address map; this one proves the ROWS of
    // every replicated table the registry declares covered. Without it the three
    // block hashes covered the ledger/actions/contract projections, the state hashes
    // covered the in-place mutation classes, and the row-count check covered
    // cardinality only, so a substitution that kept the count equal in any other
    // replicated table passed everything a follower ran.
    //
    // Called from BOTH verification paths, and the decoder is the reason it is a
    // method rather than an inline block: verifyAgainstSource returns early for
    // dbType 'decoder', whose tables have no synthetic hashes at all and so had no
    // content commitment of any kind.
    //
    // Preconditions mirror the index-map check, for the same reasons: both sides
    // opted in (the source published a non-null payload), and we are AT the source's
    // published height so the window bounds agree. The source's window and per-lookup
    // id ceilings are fed back into the local recompute, so the two sides read the
    // same rows rather than each hashing its own tail. Row-count differences are
    // SKIPPED inside compareTableContent (that is completeness, surfaced by the count
    // check); only equal-count content divergence is reported, logged and durably
    // counted, never halted on. Never throws: an advisory check must not be able to
    // break the verification pass that carries it.
    async verifyTableContentParity(source, blockHeight, remoteStatus){
        if(!this.config['TABLE_CONTENT_PARITY_CHECK']) return null;
        if(!remoteStatus || !remoteStatus.table_content_parity) return null;
        if(Number(remoteStatus.block_height) !== Number(blockHeight)) return null;
        try {
            let remoteParity = remoteStatus.table_content_parity;
            let idBounds = {};
            for(let table in (remoteParity.tables || {})){
                let e = remoteParity.tables[table];
                if(e && e.id_max !== undefined && e.id_max !== null) idBounds[table] = e.id_max;
            }
            let localParity = await this.blockHasher.computeTableContentChecksums(blockHeight, {
                window:   remoteParity.window,
                idBounds: idBounds
            });
            let res = this.hashVerifier.compareTableContent(blockHeight, localParity, remoteParity);
            if(!res.match){
                getLogger().warn('TABLE_CONTENT_PARITY mismatch at block ' + blockHeight + ' against ' + source +
                    ': ' + JSON.stringify(res.mismatches) +
                    ' (advisory, NOT halting; replicated table content diverged at equal row count)');
                await this.recordTableContentMismatch(blockHeight, res.mismatches);
            } else {
                getLogger().info('Table-content parity passed against ' + source +
                    ' (' + res.compared + ' tables compared, ' + res.skipped.length + ' skipped)');
            }
            return res;
        } catch(e){
            getLogger().error(util.format('Table-content parity check errored at block %s (advisory, ignoring):', blockHeight, e.message));
            return null;
        }
    }

    // Advisory tokens fold-column parity (NON-consensus; never halts, never throws).
    // Same preconditions as the two checks above: both sides opted in and we are AT
    // the source's published height. The source's `ahead` ticks (edited after that
    // height on its live table) are fed back as the exclusion, so both digests cover
    // the same ticks. A mismatch means this replica holds an ISSUE edit the source
    // does not, or lacks one it has: the forward class-7 carry or the rollback refold
    // went wrong.
    async verifyTokenFoldParity(source, blockHeight, remoteStatus){
        if(!this.config['TOKEN_FOLD_PARITY_CHECK']) return null;
        let remote = remoteStatus && remoteStatus.token_fold_parity;
        if(!remote || typeof remote.h !== 'string') return null;
        if(Number(remoteStatus.block_height) !== Number(blockHeight)) return null;
        try {
            let local = await this.blockHasher.computeTokenFoldChecksum(blockHeight, { exclude: remote.ahead || [] });
            if(local.h !== remote.h){
                getLogger().warn('TOKEN_FOLD_PARITY mismatch at block ' + blockHeight + ' against ' + source +
                    ': local=' + local.h + ' (' + local.n + ' rows) source=' + remote.h + ' (' + remote.n + ' rows)' +
                    ' (advisory, NOT halting; tokens owner/lock/callback/list/mint-window/bridge columns diverged)');
                await this.recordSyncStateCounter('token_fold_mismatch', blockHeight);
                return false;
            }
            getLogger().info('Token fold parity passed against ' + source + ' (' + local.n + ' rows)');
            return true;
        } catch(e){
            getLogger().error(util.format('Token fold parity check errored at block %s (advisory, ignoring):', blockHeight, e.message));
            return null;
        }
    }

    // Durable running count plus last block for one advisory mismatch kind, under
    // dbType-namespaced sync-state keys. Best-effort health signal; never throws.
    async recordSyncStateCounter(kind, blockIndex){
        try {
            if(!this.db || typeof this.db.setSyncState !== 'function') return;
            let countKey = kind + '_count:' + this.dbType;
            let cur = (typeof this.db.getSyncState === 'function') ? await this.db.getSyncState(countKey) : null;
            let n = (cur != null && Number.isFinite(Number(cur))) ? Number(cur) + 1 : 1;
            await this.db.setSyncState(countKey, String(n));
            await this.db.setSyncState(kind + '_last_block:' + this.dbType, String(blockIndex));
        } catch(e){
            // advisory; swallow
        }
    }

    // Durably count advisory table-content parity mismatches, the twin of
    // recordIndexMapMismatch above and never a consensus gate. Never throws. Also
    // stores the diverging TABLE NAMES, because unlike the index-map counter this
    // check spans ~93 tables and "which one" is the whole diagnostic; the list is
    // capped so a pathological all-tables divergence cannot write an unbounded value.
    async recordTableContentMismatch(blockIndex, mismatches){
        try {
            if(!this.db || typeof this.db.setSyncState !== 'function') return;
            let countKey = 'table_content_mismatch_count:' + this.dbType;
            let cur = (typeof this.db.getSyncState === 'function') ? await this.db.getSyncState(countKey) : null;
            let n = (cur != null && Number.isFinite(Number(cur))) ? Number(cur) + 1 : 1;
            await this.db.setSyncState(countKey, String(n));
            await this.db.setSyncState('table_content_mismatch_last_block:' + this.dbType, String(blockIndex));
            let names = (mismatches || []).map(m => m.table).slice(0, 20).join(',');
            await this.db.setSyncState('table_content_mismatch_last_tables:' + this.dbType, names);
        } catch(e){
            // advisory; swallow
        }
    }

    // Cross-check decoder snapshot completeness against a source's published
    // per-table row counts. Decoder has no synthetic ledger/actions/contract
    // hashes to compare, but a truncated or stale full snapshot still leaves the
    // follower with fewer rows than the source. verifyAgainstSource (indexer-only)
    // never runs for decoder, so this is the only completeness signal at bootstrap.
    // Best-effort and additive: a shortfall is logged loudly so operators see an
    // incomplete bootstrap; a transient /status fetch failure is swallowed so it
    // doesn't abort an otherwise-good snapshot.
    // Block-windowed decoder tables: the block-scoped and tx-scoped tables a
    // truncated (SYNC_BOOTSTRAP_DEPTH) replica retains only for [base..tip]. These
    // are the tables whose local count legitimately falls short of the source's
    // full-history count on a truncated replica. The append-only lookup (`index`)
    // tables are fully paged in out of band via the id-cursor route, so they stay
    // under the strict count check. Derived from the topology, not a hardcoded copy,
    // so it tracks any change to the decoder block-scoped/tx-scoped sets.
    truncatedWindowedTables(){
        let t = replicatedTables.getTopology('decoder');
        return new Set([].concat(t.blockScoped || [], t.txScoped || [], t.actionScoped || []));
    }

    // Returns the shortfall rows it found (an ARRAY, possibly empty) when the check
    // completed, and null when it could not run or errored, so the periodic caller can
    // tell "no gaps" from "no reading" before aging its persistent-gap state.
    // opts.requireEqualHeight (periodic sweep only): a source that moved past
    // blockHeight is "no reading", since its counts would read as a hole to repair.
    async verifyDecoderCompleteness(source, blockHeight, excludeTables, opts){
        if(this.dbType !== 'decoder') return null;
        try {
            let url = source + '/status/' + this.dbType + '/' + this.chain + '/' + this.network;
            let response = await axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
            let remoteStatus = response.data;
            let requireEqualHeight = opts && (opts.requireEqualHeight || opts.requireSnapshotHeight);
            if(requireEqualHeight && remoteStatus && remoteStatus.block_height != null &&
               Number(remoteStatus.block_height) !== Number(blockHeight)){
                getLogger().info('Decoder completeness sweep skipped: source at ' + remoteStatus.block_height +
                    ', replica at ' + blockHeight);
                return null;
            }
            // The sweep also needs counts read at that height: counts taken past it would
            // read as a hole to repair, and a null return leaves the tracked gaps unaged.
            if(requireEqualHeight && !this.remoteCountsAtHeight(remoteStatus, blockHeight)){
                getLogger().info('Decoder completeness sweep skipped: source counts read at ' +
                    this.remoteTableCountsHeight(remoteStatus) + ', replica at ' + blockHeight);
                return null;
            }

            // On a truncated replica the block-windowed tables (blocks, transactions,
            // transaction_outputs) hold only [base..tip], so comparing their local
            // count against the source's full-history /status count is a guaranteed,
            // permanent TABLE_COUNT_MISMATCH by design of the truncation, burying the
            // real signal this check exists for (residual dispensers drift, failed
            // bootstrap dumps). Exclude them from the strict count check when truncated,
            // mirroring the dispensers exclusion, and note it once at info level so the
            // scoping is visible. Append-only lookups stay strict. (Follow-up: have the
            // source's /status expose window-scoped counts (block_index >= base) so a
            // truncated replica can strictly verify its retained window.)
            let effectiveExcludes = excludeTables;
            if(this.isTruncated()){
                effectiveExcludes = new Set(excludeTables || []);
                let windowed = this.truncatedWindowedTables();
                for(let tbl of windowed) effectiveExcludes.add(tbl);
                getLogger().info('Truncated replica: skipping block-windowed tables from the decoder ' +
                    'completeness count check (' + [...windowed].join(', ') + '); append-only lookups stay strict.');
            }

            let unread = opts && opts.unread;
            let countMismatches = await this.verifyTableCounts(remoteStatus.table_counts, effectiveExcludes, { unread });
            reportDecoderCountResults(source, blockHeight, remoteStatus, countMismatches,
                opts && opts.requireEqualHeight, unread);

            // Decoder content parity (advisory). The counts above are the
            // ONLY other signal this DB has: no ledger/actions/contract hash, no state
            // hash, so an equal-count content substitution in blocks, transactions,
            // transaction_outputs or the lookups was invisible here.
            await this.verifyTableContentParity(source, blockHeight, remoteStatus);
            return countMismatches;
        } catch(e){
            getLogger().error(util.format('Decoder completeness check failed against ' + source + ':', e));
            return null;
        }
    }

    // Compare the source's published per-table row counts against this replica's
    // own counts. Returns an array of { table, sourceCount, localCount, delta } for
    // every table the source has MORE rows in than the follower (a shortfall that
    // indicates missing replicated data). Followers holding extra local rows are
    // ignored by default (decoder dispensers hard-purge, truncated windows, height
    // skew between the /status read and the local count), EXCEPT when the caller
    // passes `opts.remoteHeight` / `opts.localHeight` and they are equal: then, for
    // the tables whose registry class asserts exact row-set parity (indexer
    // stream:* with mirrored or special rollback), a replica-AHEAD delta is reported too,
    // tagged reason 'replica-ahead' (delta negative). That is the shape an
    // un-replicated source-side forward DELETE leaves (the anchor-reward winner
    // collapse on validator_rewards was invisible here for exactly this reason,
    // #5610); it is advisory and never halts.
    // Best-effort: a schema gap is reported as a full shortfall. Other count failures
    // leave the table unread for this sweep, so unknown never becomes zero or converged.
    // True when this client prunes its own sync_meta, i.e. SYNC_META_RETENTION_BLOCKS is
    // a positive window and the DB is writable. Mirrors the conditions
    // SyncService.startSyncMetaRetention starts its timer under, so the count check and
    // the sweep cannot disagree about whether local pruning is happening.
    syncMetaWindowArmed(){
        if(!this.config) return false;
        if(this.config['SYNC_MODE'] === 'server') return false;
        if(this.config['REPLICA_DB_READONLY']) return false;
        const keep = parseInt(this.config['SYNC_META_RETENTION_BLOCKS'], 10);
        return Number.isFinite(keep) && keep > 0;
    }

    shouldCompareTableCount(table, excludeTables){
        if(excludeTables && excludeTables.has(table)) return false;
        if(OPERATIONAL_LOG_TABLES.has(table)) return false;
        if(table === 'sync_meta' && this.syncMetaWindowArmed()) return false;
        return true;
    }

    validatedRemoteTableCount(table, value){
        let idCheck = validation.validateIdentifier(table);
        if(!idCheck.valid){
            getLogger().error('Rejected table name in remote table_counts: ' + table + ' (' + idCheck.reason + ')');
            return undefined;
        }
        let remote = Number(value);
        return Number.isFinite(remote) ? remote : undefined;
    }

    async localTableCountForVerification(table){
        let local;
        try {
            local = Number(await this.db.getTableCount(table));
        } catch(e){
            try { await this.healSchemaIfStale(e); } catch(healErr){ /* advisory only */ }
            if(isSchemaGapError(e)) return 0;
            let detail = e && (e.code || e.errno || e.message) || 'unknown error';
            getLogger().warn('TABLE_COUNT_UNREAD: local COUNT(*) on ' + table + ' failed (' + detail +
                '); left out of this sweep rather than read as 0 rows');
            return null;
        }
        return Number.isFinite(local) ? local : 0;
    }

    appendTableCountMismatch(mismatches, table, remote, local, exactParity){
        if(remote > local){
            mismatches.push({ table: table, sourceCount: remote, localCount: local, delta: remote - local });
        } else if(local > remote && exactParity && exactParity.has(table)){
            mismatches.push({ table: table, sourceCount: remote, localCount: local,
                delta: remote - local, reason: 'replica-ahead' });
        }
    }

    async verifyTableCounts(remoteCounts, excludeTables, opts){
        let mismatches = [];
        if(!remoteCounts || typeof remoteCounts !== 'object') return mismatches;
        let remoteHeight = opts && Number(opts.remoteHeight);
        let localHeight  = opts && Number(opts.localHeight);
        let sameHeight   = Number.isFinite(remoteHeight) && Number.isFinite(localHeight) && remoteHeight === localHeight;
        let exactParity  = (sameHeight && this.dbType === 'indexer') ? this.exactParityTables() : null;
        for(let table of Object.keys(remoteCounts)){
            if(!this.shouldCompareTableCount(table, excludeTables)) continue;
            let remote = this.validatedRemoteTableCount(table, remoteCounts[table]);
            if(remote === undefined) continue;
            let local = await this.localTableCountForVerification(table);
            if(local === null){
                if(opts && opts.unread instanceof Set) opts.unread.add(table);
                continue;
            }
            this.appendTableCountMismatch(mismatches, table, remote, local, exactParity);
        }
        return mismatches;
    }

    // Re-page the short append-only lookups from id 0, replace a persistently short
    // stream table the registry marks repairable, and return the Set it tried.
    // The ordinary pager seeds at MAX(id), so a hole below the high-water mark
    // survives every sweep (see the HOLE note in syncLookupTablesPaged); detecting it
    // and never acting is what let the BTC mainnet index_transactions gap sit for
    // four weeks. INSERT IGNORE makes a re-page idempotent, a table short for another
    // reason comes back short next sweep, and operational logs never converge, so
    // they are never re-paged. A stream table has no id cursor to re-page from, so
    // the dogecoin testnet mappings_actions replica sat 2 rows short for good; see
    // repairShortStreams. Advisory: a failed pass logs and never throws.
    async repairShortLookups(source, shortfalls){
        let lookups = new Set(replicatedTables.getTopology(this.dbType).index || []);
        let shortLookups = new Set((shortfalls || []).map(m => m && m.table)
            .filter(t => lookups.has(t) && !OPERATIONAL_LOG_TABLES.has(t)));
        if(shortLookups.size){
            try {
                await this.syncLookupTablesPaged(source, { fromZero: shortLookups });
            } catch(repairErr){
                getLogger().error(util.format('Lookup repair pass failed against ' + source + ':',
                    repairErr.message || repairErr));
            }
        }
        let shortStreams = this.persistentRepairableStreams(shortfalls);
        if(shortStreams.size) await this.repairShortStreams(source, shortStreams, shortfalls);
        return new Set([...shortLookups, ...shortStreams]);
    }

    // The short stream tables to replace this sweep: in REPLACE_REPAIR_TABLES, short for
    // one sweep less than the alert threshold (a one-sweep lag heals by itself and is
    // never touched), and under the attempt cap, since each try downloads the whole
    // table. A truncated replica holds only its retained window,
    // which can never match the source's full-history count, so it never repairs.
    persistentRepairableStreams(shortfalls){
        if(this.dbType !== 'indexer' || this.isTruncated()) return new Set();
        return new Set((shortfalls || []).map(m => m && m.table).filter(table => {
            let gap = this._replicaGaps.get(table);
            return REPLICA_GAP_REPLACE_TABLES.has(table) && gap &&
                gap.sweeps >= Math.max(1, this._replicaGapAlertSweeps - 1) &&
                (gap.repairAttempts || 0) < REPLICA_STREAM_REPAIR_ATTEMPTS;
        }));
    }

    parseRepairTableResponse(response, source, table){
        let jsonStr = decodeSnapshotBody(response.data,
            this.config['SNAPSHOT_MAX_CONTENT'], source);
        let payload;
        try {
            payload = JSON.parse(jsonStr.toString());
        } catch(parseErr){
            throw new Error('Repair table download truncated or corrupt from ' + source +
                ' (' + table + ' failed JSON.parse): ' + parseErr.message);
        }
        if(payload.schema_version !== SCHEMA_VERSION.indexer)
            throw new Error('Repair table schema mismatch for ' + table + ': server=' +
                payload.schema_version + ' client=' + SCHEMA_VERSION.indexer);
        if(payload.table !== table || !Array.isArray(payload.rows))
            throw new Error('Malformed repair table payload for ' + table);
        return { block_height: payload.block_height, rows: payload.rows };
    }

    async downloadRepairTable(source, table){
        let url = source + '/snapshot-table/' + this.dbType + '/' + this.chain + '/' +
            this.network + '/' + table;
        let response = await axios.get(url, {
            headers: this.upstreamHeaders(),
            responseType: 'arraybuffer',
            timeout: 300000,
            decompress: true,
            maxContentLength: this.config['SNAPSHOT_MAX_CONTENT']
        });
        return this.parseRepairTableResponse(response, source, table);
    }

    missingRepairTableRoute(error){
        if(!error || !error.response || error.response.status !== 404) return false;
        let data = error.response.data;
        if(Buffer.isBuffer(data)) data = data.toString();
        if(typeof data === 'string'){
            try { data = JSON.parse(data); } catch(e){ return true; }
        }
        return !!data && data.error === 'Not found';
    }

    async downloadRepairTableCompatible(source, table){
        try {
            return await this.downloadRepairTable(source, table);
        } catch(e){
            if(!this.missingRepairTableRoute(e)) throw e;
            this._legacyRepairTableSources = this._legacyRepairTableSources || new Set();
            if(!this._legacyRepairTableSources.has(source)){
                this._legacyRepairTableSources.add(source);
                getLogger().warn('Stream-table repair source lacks /snapshot-table; using legacy full snapshot');
            }
            let { snapshotData } = await this.downloadIncrementalCatchUp(source, 0);
            if(snapshotData.schema_version !== SCHEMA_VERSION.indexer)
                throw new Error('Repair table schema mismatch for ' + table + ': server=' +
                    snapshotData.schema_version + ' client=' + SCHEMA_VERSION.indexer);
            let rows = snapshotData.tables && snapshotData.tables[table];
            return { block_height: snapshotData.block_height, rows };
        }
    }

    // True when the source answered that it does not serve this table for repair: an
    // older source whose repair list is shorter than this client's.
    repairTableRefused(error){
        if(!error || !error.response || error.response.status !== 400) return false;
        let data = error.response.data;
        if(Buffer.isBuffer(data)) data = data.toString();
        if(typeof data === 'string'){
            try { data = JSON.parse(data); } catch(e){ return false; }
        }
        return !!data && data.code === 'REPAIR_TABLE_NOT_ALLOWED';
    }

    repairFailureMessage(error){
        let message = error && error.message ? error.message : String(error);
        if(/maxContentLength|content length|larger than max/i.test(message))
            return 'repair payload exceeds SNAPSHOT_MAX_CONTENT: ' + message;
        return message;
    }

    // Re-read each table through its bounded repair route and replace the replica's
    // rows only when the source height, replica branch, and observed count still match.
    // Older sources use the legacy full snapshot path until they are upgraded. A table the
    // source refuses leaves `tables`, so it costs no attempt and is asked for again.
    async repairShortStreams(source, tables, shortfalls){
        try {
            let expected = new Map((shortfalls || []).filter(m => m && tables.has(m.table))
                .map(m => [m.table, Number(m.sourceCount)]));
            for(let table of tables){
                let height = this.lastAppliedBlock;
                let reorgGeneration = this._reorgGeneration;
                let repair;
                try {
                    repair = await this.downloadRepairTableCompatible(source, table);
                } catch(e){
                    if(!this.repairTableRefused(e)) throw e;
                    tables.delete(table);
                    getLogger().warn('Stream-table repair waits: ' + source + ' does not serve ' + table + ' for repair yet.');
                    continue;
                }
                if(Number(repair.block_height) !== Number(height)){
                    getLogger().warn('Stream-table repair skipped: source moved from block ' +
                        height + ' to ' + repair.block_height + ' during the repair read.');
                    continue;
                }
                let rows = repair.rows;
                if(!Array.isArray(rows)) throw new Error('repair snapshot omitted table ' + table);
                if(Number.isFinite(expected.get(table)) && rows.length !== expected.get(table))
                    throw new Error('repair snapshot for ' + table + ' held ' + rows.length +
                        ' row(s), expected ' + expected.get(table));
                await this.replaceReplicaStreamTable(table, rows, height, reorgGeneration);
                getLogger().warn('Stream-table repair: replaced ' + table + ' from ' + source +
                    ' at block ' + height + ' (' + rows.length + ' row(s)).');
            }
        } catch(repairErr){
            getLogger().error(util.format('Stream-table repair pass failed against ' + source + ':',
                this.repairFailureMessage(repairErr)));
        }
    }

    // Swap one table in a transaction under the apply lock. The cursor lags the committed tip
    // during post-commit checks and before a catch-up finalize, so the stored tip must equal the
    // repair height with no live check pending; a halt or reorg during the reads stops the swap.
    replaceReplicaStreamTable(table, rows, expectedHeight, expectedGeneration){
        const refuseIfChanged = () => {
            if(this._halted) throw new Error('replica halted during repair read');
            if(this._reorgGeneration !== expectedGeneration)
                throw new Error('replica reorged during repair read');
        };
        return this.withApplyLock(async () => {
            refuseIfChanged();
            if(Number(this.lastAppliedBlock) !== Number(expectedHeight))
                throw new Error('replica advanced during repair read');
            const storedTip = await this.db.getLastBlock(null, { rethrow: true });
            refuseIfChanged();
            if(storedTip === null || Number(storedTip) !== Number(expectedHeight))
                throw new Error('replica committed tip ' + storedTip + ' is not the repair height ' + expectedHeight);
            if(this.liveVerifyPendingAtOrBelow(storedTip))
                throw new Error('a live block\'s post-commit checks are pending during repair');
            await this.db.beginTransaction();
            try {
                await this.db.deleteAllRows(table);
                if(rows.length) await this.applier.insertRows(table, rows);
                if(this.dbType === 'indexer' && envConfig.statsReadModelEnabledFromEnv())
                    await stats.restartFamiliesReading(this.db, table);
                if((await this.db.commitTransaction()) === false)
                    throw new Error('stream-table repair: no open transaction at commit');
            } catch(e){
                await rollbackPreservingError(this.db, e, 'Stream-table repair');
                throw e;
            }
        });
    }

    beginCompletenessSweep(source, remoteHeight){
        let interval = this.config['COMPLETENESS_CHECK_INTERVAL'];
        if(!interval || !source) return false;
        if(this._halted) return false;                        // nothing to verify onto
        if(this.lastAppliedBlock === null) return false;       // pre-bootstrap
        if(Number(remoteHeight) !== Number(this.lastAppliedBlock)) return false;
        let now = Date.now();
        if(this._lastCompletenessSweepAt && (now - this._lastCompletenessSweepAt) < interval) return false;
        // Stamp BEFORE the await: ticks keep arriving during a sweep that issues a
        // COUNT(*) per replicated table on both sides, and a stamp set afterwards lets
        // a second tick run one concurrently against the same source.
        this._lastCompletenessSweepAt = now;
        return true;
    }

    remoteStatusMatchesCompletenessHeight(remoteStatus){
        // Re-check the height against the status we just fetched: the tick that
        // triggered this may be seconds old and the source may have advanced.
        // Also require the counts themselves to describe that height (remoteCountsAtHeight).
        return (remoteStatus.block_height == null ||
            Number(remoteStatus.block_height) === Number(this.lastAppliedBlock)) &&
            this.remoteCountsAtHeight(remoteStatus, this.lastAppliedBlock);
    }

    // Return the height a source's table_counts were read at, or null when unknown.
    // A current source labels them with table_counts_height (null when a block landed
    // mid-count); an older one is trusted at block_height only while its tip equals it.
    remoteTableCountsHeight(remoteStatus){
        if(!remoteStatus || typeof remoteStatus !== 'object') return null;
        if(Object.prototype.hasOwnProperty.call(remoteStatus, 'table_counts_height')){
            let labelled = remoteStatus.table_counts_height;
            return (labelled == null || !Number.isFinite(Number(labelled))) ? null : Number(labelled);
        }
        if(remoteStatus.block_height == null) return null;
        // An older source counts its live tip, so a cached tip past block_height means
        // rows from blocks above block_height were counted too.
        if(remoteStatus.source_height != null &&
           Number(remoteStatus.source_height) !== Number(remoteStatus.block_height)) return null;
        return Number(remoteStatus.block_height);
    }

    // True when the source's table_counts describe its state at `height`, so comparing
    // them against this replica at `height` is meaningful. A source that labels nothing
    // at all (no table_counts_height and no block_height) is compared as before.
    remoteCountsAtHeight(remoteStatus, height){
        if(!remoteStatus || typeof remoteStatus !== 'object') return false;
        let labelled = Object.prototype.hasOwnProperty.call(remoteStatus, 'table_counts_height');
        if(!labelled && remoteStatus.block_height == null) return true;
        let countsHeight = this.remoteTableCountsHeight(remoteStatus);
        return countsHeight !== null && countsHeight === Number(height);
    }

    // Periodic replica-completeness sweep against the active source that sent the
    // status tick (handleEvent drops evicted sources first): the row-count
    // comparison is the only check that sees a follower short rows the consensus hashes
    // structurally cannot cover, since those hashes describe the source's computation
    // rather than what landed downstream. The bootstrap caller iterates sources[1..], so
    // a single-source replica reaches it from nowhere else; this hangs off the status
    // tick and covers both dbTypes.
    //
    // EQUAL HEIGHTS ONLY: while behind, the source legitimately holds more rows in every
    // streamed table, and a shortfall reported on ordinary lag trains operators to ignore
    // the one signal this exists to give them.
    //
    // Advisory, never halts (a hash-verified block is still a valid consensus result, the
    // bootstrap caller's posture) and best-effort, so an unreachable source logs and
    // returns rather than disturbing live following.
    async maybeVerifyCompleteness(source, remoteHeight){
        if(!this.beginCompletenessSweep(source, remoteHeight)) return;
        try {
            if(this.dbType === 'decoder'){
                let unread = new Set();
                let decoderShortfalls = await this.verifyCompletenessDecoder(source, unread);
                if(Array.isArray(decoderShortfalls)){
                    let decoderRepairTried = await this.repairShortLookups(source, decoderShortfalls);
                    await this.trackCompletenessGaps(source, decoderShortfalls, decoderRepairTried, unread);
                }
                return;
            }
            let remoteStatus = (await this.fetchCompletenessStatus(source)).data;
            if(!this.remoteStatusMatchesCompletenessHeight(remoteStatus)) return;
            let unread = new Set();
            let mismatches = await this.verifyCompletenessCounts(remoteStatus, unread);
            let { shortfalls, ahead } = this.partitionCompletenessMismatches(mismatches);
            let repairTried = new Set();
            if(shortfalls.length){
                this.reportCompletenessShortfalls(source, shortfalls);
                repairTried = await this.repairShortLookups(source, shortfalls);
            }
            if(ahead.length) this.reportCompletenessAhead(source, ahead);
            await this.trackCompletenessGaps(source, shortfalls, repairTried, unread);
            if(!mismatches.length && !unread.size && remoteStatus.table_counts)
                this.reportCompletenessPass(source);
        } catch(e){
            getLogger().error(util.format('Periodic completeness sweep failed against ' + source + ':', e.message || e));
        }
    }

    // Dispensers converges only on a reconcile cycle, so the decoder sweep excludes it.
    verifyCompletenessDecoder(source, unread){
        return this.verifyDecoderCompleteness(source, this.lastAppliedBlock,
            new Set(['dispensers']), { requireEqualHeight: true, unread });
    }

    fetchCompletenessStatus(source){
        let url = source + '/status/' + this.dbType + '/' + this.chain + '/' + this.network;
        return axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
    }

    // Pass the counts' own height, so replica-ahead fires only on counts taken at ours.
    verifyCompletenessCounts(remoteStatus, unread){
        return this.verifyTableCounts(remoteStatus.table_counts, undefined,
            { remoteHeight: this.remoteTableCountsHeight(remoteStatus), localHeight: this.lastAppliedBlock, unread });
    }

    partitionCompletenessMismatches(mismatches){
        return {
            shortfalls: mismatches.filter(m => m.reason !== 'replica-ahead'),
            ahead: mismatches.filter(m => m.reason === 'replica-ahead')
        };
    }

    // One sweep's shortfall is a detection, logged at warn: a follower one sweep
    // behind heals in about two, and an error line here tripped the roll pre-flight
    // gate on that ordinary lag. A gap that persists escalates to error through
    // REPLICA_GAP_PERSISTENT (trackReplicaGaps).
    reportCompletenessShortfalls(source, shortfalls){
        getLogger().warn('TABLE_COUNT_MISMATCH at block ' + this.lastAppliedBlock + ' against ' + source +
            '; follower may be missing replicated rows:');
        getLogger().warn(JSON.stringify(shortfalls));
    }

    reportCompletenessAhead(source, ahead){
        getLogger().error('TABLE_COUNT_REPLICA_AHEAD at block ' + this.lastAppliedBlock + ' against ' + source +
            '; follower holds rows the source deleted (un-replicated forward DELETE?):');
        getLogger().error(JSON.stringify(ahead));
    }

    // A clean completed sweep clears tracked gaps, so this runs even without shortfalls.
    trackCompletenessGaps(source, shortfalls, repairTried, unread){
        return this.trackReplicaGaps(shortfalls, {
            source: source, blockIndex: this.lastAppliedBlock, repaired: repairTried, unread
        });
    }

    reportCompletenessPass(source){
        getLogger().info('Table-count verification passed against ' + source);
    }

    // Read a numeric tunable from config, falling back to the environment and then to
    // a default, clamped at `min`. Config-first so a test or an embedding service can
    // set it directly, env second so an operator can set it on a build whose config
    // loader predates the key, and never NaN (a NaN threshold would either alert on
    // every sweep or never).
    numericSetting(key, fallback, min){
        let raw = (this.config && this.config[key] != null && this.config[key] !== '')
            ? this.config[key] : envConfig.envValueByName(key);
        let n = Number(raw);
        if(!Number.isFinite(n)) n = fallback;
        if(min != null && n < min) n = min;
        return n;
    }

    // Age the equal-height shortfall set and escalate the ones that will not close.
    //
    // The row-count sweep already detects a follower short replicated rows, but it
    // reported every detection identically at error level, so the single line that
    // means "this replica is permanently missing data" was indistinguishable from the
    // same line emitted by a count read that raced the source's /status. Operators
    // learn to skip a line that repeats forever, which is precisely how a mainnet
    // follower stayed ~2k index_transactions rows short for weeks under a green
    // status endpoint while this check fired hourly.
    //
    // So: carry per-table state across sweeps, and when a table stays short for
    // _replicaGapAlertSweeps consecutive EQUAL-HEIGHT sweeps, emit a distinct,
    // rate-limited REPLICA_GAP_PERSISTENT alert that names the age, the sweep count,
    // the delta trend and whether the client's own repair pass already failed to
    // close it, plus a durable sync-state record a monitor can read without scraping
    // logs. A gap that GROWS re-alerts immediately; a gap that closes clears its
    // state and says so, so the durable record can never outlive the gap.
    //
    // Advisory and never throws: this is a reporting layer over a check that itself
    // never halts.
    async trackReplicaGaps(shortfalls, opts){
        try {
            let o    = opts || {};
            let now  = Number.isFinite(o.now) ? o.now : Date.now();
            let seen = new Set();
            let escalate = [];
            for(let m of (shortfalls || [])){
                if(!m || !m.table || seen.has(m.table)) continue;
                seen.add(m.table);
                let entry = this._replicaGaps.get(m.table);
                if(!entry){
                    entry = {
                        table: m.table, firstSeenAt: now, firstDelta: m.delta, worstDelta: m.delta,
                        sweeps: 0, alerts: 0, lastAlertAt: 0, repairAttempts: 0
                    };
                    this._replicaGaps.set(m.table, entry);
                }
                entry.sweeps      += 1;
                entry.lastSeenAt   = now;
                entry.lastDelta    = m.delta;
                entry.sourceCount  = m.sourceCount;
                entry.localCount   = m.localCount;
                entry.lastBlock    = (o.blockIndex != null) ? o.blockIndex : entry.lastBlock;
                if(o.repaired && typeof o.repaired.has === 'function' && o.repaired.has(m.table))
                    entry.repairAttempts += 1;
                let grew = m.delta > entry.worstDelta;
                if(grew) entry.worstDelta = m.delta;
                if(entry.sweeps < this._replicaGapAlertSweeps) continue;
                let due = !entry.lastAlertAt || (now - entry.lastAlertAt) >= this._replicaGapAlertRepeatMs;
                if(grew || due) escalate.push(entry);
            }
            // Anything absent from a COMPLETED sweep has converged. Say so at the same
            // volume the alert used, so an operator who was paged sees the recovery in
            // the same journal rather than inferring it from silence.
            for(let table of [...this._replicaGaps.keys()]){
                if(seen.has(table) || (o.unread && o.unread.has(table))) continue;
                let closed = this._replicaGaps.get(table);
                this._replicaGaps.delete(table);
                if(closed.alerts || closed.sweeps >= this._replicaGapAlertSweeps)
                    getLogger().warn('REPLICA_GAP_CLOSED: ' + this.replicaLabel() + ' table ' + table +
                        ' now matches the source (was short ' + closed.lastDelta + ' row(s) for ' +
                        this.gapAgeMinutes(closed, now) + ' min across ' + closed.sweeps + ' sweep(s)).');
            }
            if(escalate.length) this.alertPersistentReplicaGaps(escalate, now, o.source);
            await this.recordReplicaGaps(now);
        } catch(e){
            // Advisory reporting layer; a failure here must not disturb the sweep.
            getLogger().error(util.format('Replica-gap tracking failed (advisory, continuing):', e.message || e));
        }
    }

    // The loud line. Separate tag from TABLE_COUNT_MISMATCH on purpose: the mismatch
    // line is a detection, this one is a verdict, and a monitor keyed on the verdict
    // tag cannot be desensitised by the detections.
    alertPersistentReplicaGaps(entries, now, source){
        let detail = entries.map(e => {
            let trend = e.lastDelta > e.firstDelta ? 'GROWING from ' + e.firstDelta
                      : (e.lastDelta < e.firstDelta ? 'closing from ' + e.firstDelta : 'unchanged');
            return e.table + ' short ' + e.lastDelta + ' row(s) (source ' + e.sourceCount +
                ' vs local ' + e.localCount + ', delta ' + trend + ', first seen ' +
                this.gapAgeMinutes(e, now) + ' min ago across ' + e.sweeps + ' equal-height sweep(s)' +
                (e.repairAttempts ? ', ' + e.repairAttempts + ' self-repair pass(es) did NOT close it' : '') + ')';
        }).join('; ');
        getLogger().error('REPLICA_GAP_PERSISTENT: ' + this.replicaLabel() +
            ' is missing replicated rows that repeated sweeps are not closing at block ' +
            (entries[0].lastBlock != null ? entries[0].lastBlock : 'unknown') +
            (source ? ' against ' + source : '') + ': ' + detail +
            '. The consensus hashes describe the source computation and structurally cannot see this, ' +
            'so the replica keeps reporting healthy while serving incomplete data: operator action required ' +
            '(re-dump the named table(s) from the source).');
        for(let e of entries){ e.alerts += 1; e.lastAlertAt = now; }
    }

    // Durable, monitorable twin of the alert above (the same best-effort sync-state
    // channel the parity counters use, never a consensus gate, never throws). Written
    // only while persistent gaps exist, and cleared exactly once when the last one
    // closes so no key can report a gap that is gone.
    async recordReplicaGaps(now){
        let persistent = this.getReplicaGaps();
        try {
            if(!this.db || typeof this.db.setSyncState !== 'function') return;
            if(!persistent.length){
                if(!this._replicaGapRecorded) return;
                this._replicaGapRecorded = false;
                await this.db.setSyncState('replica_gap_tables:' + this.dbType, '');
                await this.db.setSyncState('replica_gap_since:' + this.dbType, '');
                await this.db.setSyncState('replica_gap_sweeps:' + this.dbType, '0');
                return;
            }
            // table:delta pairs, capped: a pathological all-tables shortfall must not
            // write an unbounded value into sync state.
            let names = persistent.slice(0, 20).map(g => g.table + ':' + g.delta).join(',');
            let oldest = Math.min(...persistent.map(g => g.firstSeenAt));
            let sweeps = Math.max(...persistent.map(g => g.sweeps));
            await this.db.setSyncState('replica_gap_tables:' + this.dbType, names);
            await this.db.setSyncState('replica_gap_since:' + this.dbType, String(oldest));
            await this.db.setSyncState('replica_gap_sweeps:' + this.dbType, String(sweeps));
            await this.db.setSyncState('replica_gap_last_block:' + this.dbType,
                String(persistent[0].last_block != null ? persistent[0].last_block : ''));
            this._replicaGapRecorded = true;
        } catch(e){
            // advisory; swallow (mirrors the parity counters)
        }
    }

    // Persistent gaps only, worst delta first, in a shape a status row can publish so
    // a monitor alerts on a non-empty array instead of log-scraping. A shortfall that
    // has not yet crossed the sweep threshold is deliberately absent: it may still be
    // a count/status race, and publishing it would rebuild the desensitising signal
    // this whole path exists to replace.
    getReplicaGaps(){
        return [...this._replicaGaps.values()]
            .filter(e => e.sweeps >= this._replicaGapAlertSweeps)
            .sort((a, b) => b.lastDelta - a.lastDelta)
            .map(e => ({
                table: e.table, delta: e.lastDelta, source_count: e.sourceCount,
                local_count: e.localCount, sweeps: e.sweeps, first_seen_at: e.firstSeenAt,
                alerts: e.alerts, repair_attempts: e.repairAttempts, last_block: e.lastBlock
            }));
    }

    replicaLabel(){
        return this.chain + '/' + this.network + '/' + this.dbType + ' follower';
    }

    gapAgeMinutes(entry, now){
        return Math.round(Math.max(0, now - entry.firstSeenAt) / 60000);
    }

    // Indexer tables whose registry class asserts exact row-set parity with the
    // source: streamed forward (stream:*) and mirrored on rollback, including
    // special mirrored deletes. Derived from
    // tableLifecycle so there is no second hand-maintained list; snapshot / local /
    // hub-mirror / follower-derived / lookup classes (where extra local rows can be
    // legitimate) are excluded by construction.
    exactParityTables(){
        if(!this._exactParityTableSet){
            this._exactParityTableSet = new Set(tableLifecycle.tablesWhere(t =>
                t.owner === 'indexer' && /^stream:/.test(t.replication) &&
                (t.replicaRollback === 'mirror' || t.replicaRollback === 'special')));
        }
        return this._exactParityTableSet;
    }

    // Decide whether to reconcile the decoder `dispensers` table on this catch-up cycle
    // (advances the per-process cycle counter as a side effect). Reconcile when:
    //   (a) firstResume  - nothing reconciled yet this process (a resume that skipped
    //       bootstrap), so a resumed replica converges dispensers promptly instead of
    //       serving up to `every` cycles of stale rows;
    //   (b) periodic     - every Nth catch-up in steady state (DISPENSERS_RECONCILE_EVERY,
    //       default 20), since dispensers cannot ride the block stream;
    //   (c) intervalDue  - the last reconcile is older than DISPENSERS_RECONCILE_MAX_INTERVAL_MS
    //       (default 30 min; 0 disables), so a slow/stalled catch-up cadence cannot let
    //       dispensers drift unbounded in wall-clock time. Sampled from the recurring
    //       status tick as well as from this catch-up path (see
    //       dispenserReconcileIntervalDue and its caller in handleEvent), because a
    //       healthy live-following replica never enters a catch-up at all, which is
    //       precisely the cadence this clause claims to bound.
    //   (d) afterReorg   - a reorg rollback ran since the last attempt: the source rewrote
    //       dispensers off-stream for the orphaned blocks, and the follower's rollback
    //       leaves them alone, so the table is known stale (see applyReorgRollback). A
    //       failed attempt retries after DISPENSERS_RECONCILE_REORG_RETRY_MS.
    // `_lastDispenserReconcileAt` is stamped by reconcileDispensers on success (covering
    // the from-height bootstrap reconcile too), so firstResume is false once any has run.
    shouldReconcileDispensers(nowMs){
        this._catchUpCount = (this._catchUpCount || 0) + 1;
        let every = parseInt(this.config['DISPENSERS_RECONCILE_EVERY'], 10);
        if(isNaN(every) || every < 1) every = 20;
        let firstResume = (this._lastDispenserReconcileAt == null);
        let periodic    = (this._catchUpCount % every === 0);
        let afterReorg  = (this._dispenserReconcileAfterReorg === true);
        let reorgRetry  = dispenserReorgRetryDue(this, nowMs);
        let pending     = (this._dispenserReconcilePending === true);
        // Free function, not this.dispenserReconcileIntervalDue: this method is exercised
        // through prototype.call with hand-built contexts, which carry config and the stamp
        // and nothing else.
        return firstResume || periodic || afterReorg || reorgRetry || pending ||
               dispenserIntervalDue(this.config, this._lastDispenserReconcileAt, nowMs);
    }

    // Wall-clock term of the reconcile decision, WITHOUT shouldReconcileDispensers'
    // cycle-counter side effect, so a recurring caller can sample the same bound without
    // corrupting the every-Nth catch-up cadence. Falls back to the last attempt, else the
    // live-follow start, so a replica that never reconciled is bounded too.
    dispenserReconcileIntervalDue(nowMs){
        let since = latestTime(this._lastDispenserReconcileAttemptAt, this._dispenserClockArmedAt);
        return dispenserIntervalDue(this.config, this._lastDispenserReconcileAt, nowMs, since);
    }

    // Re-fetch the decoder `dispensers` table in full and replace the local copy.
    // dispensers cannot ride the block stream or the id-cursor lookup paging (no
    // monotonic id; the decoder soft-expires then hard-purges rows), so a truncated
    // bootstrap never seeds it and an incremental catch-up lets it drift. The source
    // serves the whole table in one statement-consistent response (the has_more walk
    // stays so a source that still pages completes too). Paging must advance a numeric
    // cursor and stays within one response-size budget and a fixed page count. Every
    // bound throws because returning a partial dump would delete unfetched rows. The
    // atomic replace (ClientApplier.applyDispensersReplace) converges it. Decoder-only, best-effort:
    // any fetch/parse failure aborts WITHOUT touching the local table. Every page is
    // checked against SCHEMA_VERSION like the lookup-page and snapshot channels, so a
    // code-version mismatch aborts before the replace (the status-tick caller has no
    // earlier version-checked apply in front of it).
    dispenserPageAnchor(anchor, page){
        let pinned = Object.prototype.hasOwnProperty.call(page, 'block_height');
        let mode = pinned ? 'pinned' : 'legacy';
        let height = page.block_height == null ? null : Number(page.block_height);
        let hash = page.block_hash == null ? null : String(page.block_hash);
        if(pinned && height !== null && !Number.isSafeInteger(height))
            throw new Error('Dispensers page has invalid block_height');
        if(anchor.mode && (anchor.mode !== mode || anchor.height !== height || anchor.hash !== hash)){
            let error = new Error('Dispensers pages disagree on source block identity');
            error.dispenserAnchorMismatch = true;
            throw error;
        }
        return { mode, height, hash };
    }

    async fetchDispensersDump(source, expected){
        let all = [], afterTx = null, afterAddr = null;
        let anchor = { mode: null, height: null, hash: null };
        let totalBytes = 0, complete = false;
        const maxBytes = positiveSafeInteger(
            this.config['SNAPSHOT_MAX_CONTENT'], DEFAULT_SNAPSHOT_MAX_CONTENT);
        for(let pageNumber = 0; pageNumber < DISPENSERS_MAX_PAGES; pageNumber++){
            let url = source + '/snapshot-dispensers/' + this.dbType + '/' + this.chain + '/' + this.network +
                (afterTx !== null ? '?after_tx=' + afterTx + '&after_addr=' + afterAddr : '');
            let response = await axios.get(url, { headers: ClientSync.prototype.upstreamHeaders.call(this),
                responseType: 'arraybuffer', timeout: 300000, decompress: true,
                maxContentLength: this.config['SNAPSHOT_MAX_CONTENT'] });
            let jsonStr = decodeSnapshotBody(response.data,
                this.config['SNAPSHOT_MAX_CONTENT'], source);
            totalBytes += decodedBodyLength(jsonStr);
            if(totalBytes > maxBytes)
                throw new Error('Dispensers paging from ' + source + ' exceeded ' +
                    maxBytes + ' decoded bytes in total');
            let page = JSON.parse(jsonStr.toString());
            if(page.schema_version !== expected)
                throw new Error('Dispensers page schema mismatch: server=' +
                    page.schema_version + ' client=' + expected);
            anchor = ClientSync.prototype.dispenserPageAnchor.call(this, anchor, page);
            let rows = Array.isArray(page.rows) ? page.rows : [];
            for(let row of rows) all.push(row);
            if(!page.has_more || rows.length === 0){
                complete = true;
                break;
            }
            const next = nextDispenserCursor(page, afterTx, afterAddr, source);
            afterTx = next.tx;
            afterAddr = next.addr;
        }
        if(!complete)
            throw new Error('Dispensers paging from ' + source + ' exceeded ' +
                DISPENSERS_MAX_PAGES + ' pages');
        return { all, anchor };
    }

    deferDispenserReconcile(reason){
        this._dispenserReconcilePending = true;
        getLogger().warn('Dispensers reconcile skipped: ' + reason);
        return false;
    }

    async applyDispensersDump(dump, startHeight){
        let { all, anchor } = dump;
        if(anchor.mode === 'pinned'){
            if(startHeight == null || anchor.height !== Number(startHeight))
                return ClientSync.prototype.deferDispenserReconcile.call(this, 'source at block ' + anchor.height +
                    ', replica at ' + startHeight);
            if(anchor.hash == null)
                return ClientSync.prototype.deferDispenserReconcile.call(this,
                    'source block hash is unresolved at block ' + startHeight);
            if(this.lastHashes && this.lastHashes.block_hash != null && this.lastHashes.block_hash !== anchor.hash)
                return ClientSync.prototype.deferDispenserReconcile.call(this,
                    'source and replica hashes differ at block ' + startHeight);
        } else if(!this._warnedLegacyDispenserHeight){
            this._warnedLegacyDispenserHeight = true;
            getLogger().warn('Dispensers source has no block identity; applying legacy unpinned dump');
        }
        let skipReason = null;
        await this.withApplyLock(async () => {
            if(this._halted){
                skipReason = 'replica halted during download';
                return;
            }
            if(anchor.mode === 'pinned' && Number(this.lastAppliedBlock) !== Number(startHeight)){
                skipReason = 'replica advanced from block ' + startHeight + ' during download';
                return;
            }
            if(anchor.mode === 'pinned'){
                let tip = await this.db.getBlockHashRow(startHeight, null, { rethrow: true });
                if(!tip || tip.block_hash == null || tip.block_hash !== anchor.hash){
                    skipReason = 'replica block hash changed at block ' + startHeight;
                    return;
                }
            }
            if(this._halted){
                skipReason = 'replica halted before dispensers replace';
                return;
            }
            await this.applier.applyDispensersReplace(all);
        });
        return skipReason ? ClientSync.prototype.deferDispenserReconcile.call(this, skipReason) : true;
    }

    // Returns true only once the replace has committed, false on every skip or failure.
    async reconcileDispensers(source){
        if(this.dbType !== 'decoder' || !source) return false;
        let attemptAt = Date.now();
        let startHeight = this.lastAppliedBlock;
        let wasAfterReorg = (this._dispenserReconcileAfterReorg === true) ||
            dispenserReorgRetryDue(this, attemptAt);
        this._dispenserReconcileAfterReorg = false;
        try {
            let dump = await ClientSync.prototype.fetchDispensersDump.call(
                this, source, SCHEMA_VERSION[this.dbType]);
            if(!await ClientSync.prototype.applyDispensersDump.call(this, dump, startHeight)) return false;
            this._lastDispenserReconcileAttemptAt = attemptAt;
            this._lastDispenserReconcileAt = Date.now();
            this._dispenserReorgRetryAt = null;
            this._dispenserReconcilePending = false;
            getLogger().info('Dispensers reconcile: replaced ' + dump.all.length + ' rows from ' + source +
                ' for ' + this.chain + '/' + this.network);
            return true;
        } catch(e){
            if(e && e.dispenserAnchorMismatch) this._dispenserReconcilePending = true;
            else this._lastDispenserReconcileAttemptAt = attemptAt;
            if(wasAfterReorg){
                let retryMs = parseInt(this.config['DISPENSERS_RECONCILE_REORG_RETRY_MS'], 10);
                if(isNaN(retryMs) || retryMs < 0) retryMs = 300000;
                this._dispenserReorgRetryAt = attemptAt + retryMs;
            }
            getLogger().error(util.format('Dispensers reconcile failed against ' + source +
                ' (local table left intact):', (e && e.message) ? e.message : e));
            try { await this.healSchemaIfStale(e); } catch(healErr){ /* advisory only */ }
            return false;
        }
    }

    connectWebSockets(){
        for(let i = 0; i < this.sources.length; i++){
            this.connectWebSocket(this.sources[i], i);
        }
    }

    connectWebSocket(source, sourceIndex){
        if(this._stopping) return;
        this.cancelReconnect(sourceIndex);
        if(this._evictedSources.has(sourceIndex)){
            getLogger().warn('Not reconnecting evicted source ' + source + ' for ' +
                this.chain + '/' + this.network + '/' + this.dbType);
            return;
        }
        const ws = this.createWebSocket(source, sourceIndex);
        if(!ws) return;

        const previous = this.wsConns[sourceIndex];
        this.registerWebSocketHandlers(ws, source, sourceIndex);
        this.wsConns[sourceIndex] = ws;
        if(previous && previous !== ws){
            try {
                if(typeof previous.terminate === 'function') previous.terminate();
                else previous.close();
            } catch(e){ /* best-effort */ }
        }
    }

    createWebSocket(source, sourceIndex){
        // Per-chain sync mode preference: 'full' (default) or 'infra-only', resolved
        // once in the constructor (SYNC_MODE_<CHAIN>), which also refuses the
        // infra-only + halting-verification combination before any connect.
        let syncMode = this._syncMode || 'full';
        let modeQs   = (syncMode === 'infra-only') ? '?sync_mode=infra-only' : '';
        let wsUrl    = source.replace(/^http/, 'ws') + '/subscribe/' + this.dbType + '/' + this.chain + '/' + this.network + modeQs;
        if(!this.isSourceReconnecting(sourceIndex))
            getLogger().info('Connecting WebSocket to ' + wsUrl + ' (sync_mode=' + syncMode + ')');

        let ws;
        try {
            // The server's upgrade handler runs the same Bearer check as the REST
            // routes, so a keyed source drops a headerless handshake with a bare 401
            // and the client falls into its reconnect loop with no streaming sync.
            ws = new WebSocket(wsUrl, {
                maxPayload: this.config['WS_MAX_PAYLOAD'],
                headers:    this.upstreamHeaders()
            });
        } catch(e){
            this.noteSourceError(sourceIndex, e);
            if(!this.isSourceReconnecting(sourceIndex))
                getLogger().error(util.format('WebSocket connection error:', e));
            this.markSourceNeedsRecovery(sourceIndex);
            this.scheduleReconnect(source, sourceIndex);
            return;
        }

        return ws;
    }

    // Permanent eviction means the source will never reconnect and never owes catch-up.
    markSourceNeedsRecovery(sourceIndex){
        if(this._evictedSources.has(sourceIndex)) return;
        this._sourcesNeedingRecovery.add(sourceIndex);
    }

    registerWebSocketHandlers(ws, source, sourceIndex){
        ws.on('open', () => this.handleWebSocketOpen(source, sourceIndex, ws));
        ws.on('message', data => this.handleWebSocketMessage(data, source, sourceIndex, ws));
        ws.on('close', () => this.handleWebSocketClose(source, sourceIndex, ws));
        ws.on('error', err => this.handleWebSocketError(err, source, sourceIndex, ws));
    }

    handleWebSocketOpen(source, sourceIndex, ws){
        if(ws && this.wsConns[sourceIndex] !== ws) return;
        if(!this.isSourceReconnecting(sourceIndex))
            getLogger().info('WebSocket connected to ' + source + ' for ' + this.chain + '/' + this.network);
        this.cancelReconnect(sourceIndex);
        this._provenWsSources.delete(sourceIndex);
        this.resetStaleChecks(sourceIndex);
        this._sourceLastWsEventAt.set(sourceIndex, Date.now());
        this.armStreamWatchdog(source, sourceIndex, ws);
    }

    reserveWebSocketEvent(sourceIndex, bytes){
        const maxPayload = positiveSafeInteger(this.config['WS_MAX_PAYLOAD'], 1048576);
        const maxBytes = Math.max(maxPayload, positiveSafeInteger(
            this.config['WS_MAX_PENDING_BYTES_PER_SOURCE'], Math.max(16777216, 4 * maxPayload)));
        const maxEvents = positiveSafeInteger(this.config['WS_MAX_PENDING_EVENTS_PER_SOURCE'], 1000);
        const events = (this._wsPendingEventCount.get(sourceIndex) || 0) + 1;
        const pendingBytes = (this._wsPendingBytes.get(sourceIndex) || 0) + bytes;
        const reservation = { accepted: events <= maxEvents && pendingBytes <= maxBytes,
            events, bytes: pendingBytes, maxEvents, maxBytes };
        if(!reservation.accepted) return reservation;
        this._wsPendingEventCount.set(sourceIndex, events);
        this._wsPendingBytes.set(sourceIndex, pendingBytes);
        return reservation;
    }

    releaseWebSocketEvent(sourceIndex, bytes){
        const events = Math.max(0, (this._wsPendingEventCount.get(sourceIndex) || 0) - 1);
        const pendingBytes = Math.max(0, (this._wsPendingBytes.get(sourceIndex) || 0) - bytes);
        if(events === 0 && pendingBytes === 0){
            this._wsPendingEventCount.delete(sourceIndex);
            this._wsPendingBytes.delete(sourceIndex);
            return;
        }
        this._wsPendingEventCount.set(sourceIndex, events);
        this._wsPendingBytes.set(sourceIndex, pendingBytes);
    }

    disconnectWebSocketForRecovery(source, sourceIndex, ws){
        this.markSourceNeedsRecovery(sourceIndex);
        this._upstreamStatus.delete(sourceIndex);
        this.clearStreamWatchdog(sourceIndex);
        if(!ws || this.wsConns[sourceIndex] === ws) this.wsConns[sourceIndex] = null;
        try {
            if(ws && typeof ws.terminate === 'function') ws.terminate();
            else if(ws) ws.close();
        } catch(e){ /* best-effort */ }
        this.scheduleReconnect(source, sourceIndex);
    }

    queueWebSocketEvent(event, sourceIndex, bytes){
        this._wsEventChain = (this._wsEventChain || Promise.resolve())
            .then(() => this.handleEvent(event, sourceIndex))
            .catch(e => this.handleWsChainError(e))
            .finally(() => this.releaseWebSocketEvent(sourceIndex, bytes));
    }

    handleWebSocketMessage(data, source, sourceIndex, ws){
        if(ws && this.wsConns[sourceIndex] !== ws) return;
        // A socket closing after eviction must not refresh liveness or tip state.
        if(this._evictedSources.has(sourceIndex)) return;
        // Synchronous chaining keeps gap detection and apply work atomic and ordered
        // because ws does not await async listeners.
        let event;
        try {
            event = JSON.parse(data.toString());
            let check = validation.validateWsEvent(event);
            if(!check.valid){
                getLogger().error('Invalid WS event from ' + source + ': ' + check.reason);
                return;
            }
        } catch(e){
            getLogger().error(util.format('Error parsing WebSocket message:', e));
            return;
        }
        const bytes = Buffer.isBuffer(data) ? data.length : Buffer.byteLength(String(data));
        const reservation = this.reserveWebSocketEvent(sourceIndex, bytes);
        if(!reservation.accepted){
            getLogger().warn('WebSocket event queue from ' + source + ' exceeded its per-source limit for ' +
                this.chain + '/' + this.network + '/' + this.dbType + ': ' + reservation.events + '/' +
                reservation.maxEvents + ' events and ' + reservation.bytes + '/' + reservation.maxBytes +
                ' bytes; disconnecting and recovering by catch-up');
            this.disconnectWebSocketForRecovery(source, sourceIndex, ws);
            return;
        }
        if(!this._provenWsSources.has(sourceIndex)){
            this._provenWsSources.add(sourceIndex);
            this.sourceReconnected(sourceIndex);
            if(this._sourcesNeedingRecovery.delete(sourceIndex) && this.running && this.lastAppliedBlock !== null){
                const since = this.lastAppliedBlock + 1;
                getLogger().info('WebSocket restored from ' + source + '; re-verifying any unverified tail of ' +
                    this.chain + '/' + this.network + '/' + this.dbType +
                    ' and resuming from committed block ' + since);
                const recovery = Promise.resolve().then(() => this.incrementalCatchUp(since));
                this.trackInFlight(recovery).catch(e => this.handleWsChainError(e));
            }
        }
        // Stamp liveness on receipt so freshness reflects when the server last speaks,
        // not when apply work finishes. Every valid event type counts.
        this._lastWsEventAt = Date.now();
        this._sourceLastWsEventAt.set(sourceIndex, this._lastWsEventAt);
        let reportedTip = null;
        if(event.type === 'block') reportedTip = event.block_index;
        else if(event.type === 'status'){
            reportedTip = (typeof event.source_block_height === 'number')
                ? event.source_block_height : event.block_height;
        }
        if(typeof reportedTip === 'number' && Number.isFinite(reportedTip))
            this._sourceLastReportedTip.set(sourceIndex, reportedTip);
        this.resetStaleChecks(sourceIndex);
        this.armStreamWatchdog(source, sourceIndex, ws);
        this.queueWebSocketEvent(event, sourceIndex, bytes);
    }

    handleWebSocketClose(source, sourceIndex, ws){
        if(ws && this.wsConns[sourceIndex] !== ws) return;
        if(!this.isSourceReconnecting(sourceIndex)) getLogger().info('WebSocket disconnected from ' + source);
        if(!ws || this.wsConns[sourceIndex] === ws) this.wsConns[sourceIndex] = null;
        this.clearStreamWatchdog(sourceIndex);
        this._sourceLastWsEventAt.delete(sourceIndex);
        this._provenWsSources.delete(sourceIndex);
        if(this.running) this.markSourceNeedsRecovery(sourceIndex);
        // A disconnected source provides no evidence about upstream freshness, so its
        // last verdict cannot continue certifying that source.
        this._upstreamStatus.delete(sourceIndex);
        this.scheduleReconnect(source, sourceIndex);
    }

    handleWebSocketError(err, source, sourceIndex, ws){
        if(!this.isSourceReconnecting(sourceIndex))
            getLogger().error(util.format('WebSocket error from ' + source + ':', err && err.message));
        if(sourceIndex !== undefined) this.noteSourceError(sourceIndex, err);
        if(!this.running || sourceIndex === undefined || (ws && this.wsConns[sourceIndex] !== ws)) return;
        this.markSourceNeedsRecovery(sourceIndex);
        this.scheduleReconnect(source, sourceIndex);
    }

    // Terminal-error gate for the serialized WS event chain. Ordinary handler
    // errors are logged and the chain stays alive (the next event repairs state),
    // but permanent bootstrap exhaustion reached mid-stream (the size-cap fallback
    // in runIncrementalCatchUp) is unrecoverable: log-and-drop would keep the
    // process alive with running=true while the replica never advances, so the
    // supervisor never restarts it. Honor the documented restart contract
    // (SyncService sync.start().catch -> process.exit(1)) from this path too.
    handleWsChainError(e){
        if(e instanceof BootstrapExhaustedError){
            getLogger().error(util.format('Bootstrap exhausted mid-stream for ' + this.chain + '/' +
                this.network + '/' + this.dbType + '; exiting for supervised restart:', e));
            process.exit(1);
            return; // reached only when process.exit is stubbed (tests)
        }
        getLogger().error(util.format('Error handling WebSocket message:', e));
    }

    scheduleReconnect(source, sourceIndex){
        if(!this.running) return;
        // An evicted (Byzantine-suspected) source stays disconnected: reconnecting it
        // would re-admit it to the stream it was evicted from.
        if(this._evictedSources.has(sourceIndex)){
            getLogger().warn('Not reconnecting evicted source ' + source + ' for ' +
                this.chain + '/' + this.network + '/' + this.dbType);
            return;
        }
        if(this._reconnectTimers.has(sourceIndex)) return;
        // Each armed timer is one failed attempt, so an error and the close that
        // follows it advance the backoff once.
        const delay = this.nextReconnectDelay(sourceIndex);
        const timer = setTimeout(() => {
            this._reconnectTimers.delete(sourceIndex);
            if(this.running && !this._evictedSources.has(sourceIndex))
                this.connectWebSocket(source, sourceIndex);
        }, delay);
        this._reconnectTimers.set(sourceIndex, timer);
    }

    cancelReconnect(sourceIndex){
        const timer = this._reconnectTimers.get(sourceIndex);
        if(timer) clearTimeout(timer);
        this._reconnectTimers.delete(sourceIndex);
    }

    clearStreamWatchdog(sourceIndex){
        const timer = this._streamWatchdogs.get(sourceIndex);
        if(timer) clearTimeout(timer);
        this._streamWatchdogs.delete(sourceIndex);
    }

    // retryDelayMs paces a repeat check of a stream already found stale; without
    // it the check runs when the stream has been silent for CLIENT_SOURCE_STALE_MS.
    armStreamWatchdog(source, sourceIndex, ws, retryDelayMs){
        this.clearStreamWatchdog(sourceIndex);
        if(!this.running) return;
        const staleMs = Number(this.config['CLIENT_SOURCE_STALE_MS']);
        if(!Number.isFinite(staleMs) || staleMs <= 0) return;
        let lastEventAt = this._sourceLastWsEventAt.get(sourceIndex);
        if(typeof lastEventAt !== 'number') lastEventAt = Date.now();
        const remaining = Math.max(retryDelayMs || 1, staleMs - (Date.now() - lastEventAt) + 1);
        const timer = setTimeout(() => {
            this._streamWatchdogs.delete(sourceIndex);
            if(!this.running || (ws && this.wsConns[sourceIndex] !== ws)) return;
            const seenAt = this._sourceLastWsEventAt.get(sourceIndex);
            if(typeof seenAt === 'number' && Date.now() - seenAt <= staleMs){
                this.armStreamWatchdog(source, sourceIndex, ws);
                return;
            }
            this.reconnectStaleStreamIfSourceAdvanced(source, sourceIndex, ws, staleMs, seenAt)
                .catch(e => {
                    if(this.running && (!ws || this.wsConns[sourceIndex] === ws))
                        this.armStreamWatchdog(source, sourceIndex, ws, this.nextStaleCheckDelay(sourceIndex, e));
                });
        }, remaining);
        this._streamWatchdogs.set(sourceIndex, timer);
    }

    async reconnectStaleStreamIfSourceAdvanced(source, sourceIndex, ws, staleMs, staleSeenAt){
        const url = source + '/status/' + this.dbType + '/' + this.chain + '/' + this.network;
        const response = await axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
        this.statusCheckAnswered(sourceIndex);
        const status = response.data || {};
        const sourceTip = (typeof status.source_height === 'number')
            ? status.source_height : status.block_height;
        const reportedTip = this._sourceLastReportedTip.has(sourceIndex)
            ? this._sourceLastReportedTip.get(sourceIndex) : this.lastAppliedBlock;

        if(!this.running || (ws && this.wsConns[sourceIndex] !== ws)) return;
        const currentSeenAt = this._sourceLastWsEventAt.get(sourceIndex);
        if(currentSeenAt !== staleSeenAt ||
           (typeof currentSeenAt === 'number' && Date.now() - currentSeenAt <= staleMs)) return;
        if(typeof sourceTip !== 'number' || !Number.isFinite(sourceTip) ||
           typeof reportedTip !== 'number' || !Number.isFinite(reportedTip) ||
           sourceTip <= reportedTip){
            this.armStreamWatchdog(source, sourceIndex, ws, this.nextStaleCheckDelay(sourceIndex, null));
            return;
        }

        getLogger().warn('WebSocket stream from ' + source + ' has produced no sync event for ' +
            staleMs + 'ms while its source tip advanced from ' + reportedTip + ' to ' + sourceTip +
            '; reconnecting ' + this.chain + '/' + this.network + '/' + this.dbType);
        this.disconnectWebSocketForRecovery(source, sourceIndex, ws);
    }

    // Guard on _stopping rather than running: catch-up deliberately runs before start()
    // sets running, and a stopped client is never restarted.
    async handleEvent(event, sourceIndex){
        if(this._stopping) return;
        // Eviction can land inside a block event already on the chain, so events from
        // that source may be queued behind it. None of them may drive replica state.
        if(this._evictedSources.has(sourceIndex)) return;
        if(event.type === 'block'){
            updateLastKnownServerBlock(this, event.block_index);
            await this.handleBlock(event, sourceIndex);
        } else if(event.type === 'reorg'){
            await this.handleSourceReorg(event, sourceIndex);
        } else if(event.type === 'status'){
            updateLastKnownServerBlock(this, event.block_height);
            // Keep the server's replication verdict even when its height stalls.
            // Preserve evidence that a frozen upstream reports on later status ticks.
            // Record the verdict before any gap recovery starts.
            this.recordUpstreamStatus(sourceIndex, event);
            let catchUpStart = statusGapStart(this, event.block_height);
            if(catchUpStart !== null)
                await this.incrementalCatchUp(catchUpStart);
            if(this._stopping) return;
            if(shouldReconcileDispensersOnStatus(this)){
                this._dispenserReconcileInFlight = true;
                try { await this.reconcileDispensers(this.sources[sourceIndex]); }
                finally { this._dispenserReconcileInFlight = false; }
            }
            if(this._stopping) return;
            // Sweep completeness on the recurring status signal. The helper applies its
            // own throttle and equal-height policy and queries the same source that sent
            // this status event.
            await this.maybeVerifyCompleteness(this.sources[sourceIndex], event.block_height);
        }
    }

    // Unwind the orphaned tip a head-fork detector just found, then re-fetch it.
    //
    // A bare incrementalCatchUp(tip + 1) on either fork branch cannot reach the fork:
    // the sinceBlock argument is inert because runIncrementalCatchUp re-reads the DB
    // tip itself and resolves since = dbTip + 1. With the orphan still committed that
    // asks the source for /since/<orphan + 1>, which either 404s at the source's own
    // tip or streams later blocks on top of the orphaned row, leaving the decoder
    // silently diverged and the indexer wedged on the orphaned predecessor.
    // Route the rewind through handleReorg, the one proven unwind path (depth guard,
    // lastAppliedBlock/lastHashes kept in step, durable fail-closed halt when the
    // rollback itself fails), so the DB tip actually moves and the follow-up catch-up
    // resolves since = <forked height>. incrementalCatchUp refuses while _halted, so a
    // rollback that failed closed can never be followed by an advance.
    async rewindForkedHead(blockIndex, retroactiveReports, retroactive){
        await this.handleReorg({ block_index: blockIndex, retroactive }, retroactiveReports);
        await this.incrementalCatchUp(this.lastAppliedBlock + 1);
    }

    // True when a live decoder block at tip + 1 names a parent other than the committed
    // tip: a reorg replaced the tip while its `reorg` broadcast was lost (it is never
    // replayed on reconnect). Unresolvable linkage reads as linked, never as a fork.
    async decoderTipReplaced(event){
        let rows = (event && event.data) || {};
        let blockRow = (rows.blocks || []).find(b => b && Number(b.block_index) === Number(event.block_index));
        return await decoderLinkBroken(blockRow, rows.index_transactions,
            this.lastHashes && this.lastHashes.block_hash, this.db);
    }

    // Catch-up twin of decoderTipReplaced: true, after rewinding the tip, when a decoder
    // window's first block does not build on the committed tip, so the window must not
    // land. It runs inside incrementalCatchUp's in-flight runner, so it flags a re-run
    // rather than awaiting a catch-up (which would wait on itself).
    //
    // Fail-closed: a lagging in-memory cursor is resynced from the committed tip, and a
    // skip_lookups window is snapshotted after the lookups were paged, so
    // its join parent id can name a row the replica lacks. `lookupSource` (set for that
    // case) re-pages the lookups first, and a parent or tip hash that still does not
    // resolve throws, aborting this pass for the next trigger to retry, never "linked".
    async rewindIfCatchUpForked(snapshotData, sinceBlock, dbTip, lookupSource){
        if(this.dbType !== 'decoder' || dbTip === null) return false;
        let tables = (snapshotData && snapshotData.tables) || {};
        let joinRow = (tables.blocks || []).find(b => b && Number(b.block_index) === sinceBlock);
        if(!joinRow) return false;
        if(lookupSource) await this.syncLookupTablesPaged(lookupSource);
        let tip;
        if(this.lastAppliedBlock !== dbTip){
            const oldCursor = this.lastAppliedBlock;
            const resynced = await this.withApplyLock(async () => {
                const currentTip = await this.db.getLastBlock(null, { rethrow: true });
                if(currentTip !== dbTip) return 'moved';
                const row = await this.db.getBlockHashRow(dbTip, null, { rethrow: true });
                if(row === null) throw new Error('Decoder committed tip ' + dbTip +
                    ' hash is unresolved while resyncing the catch-up cursor');
                this.lastAppliedBlock = dbTip;
                this.lastHashes = row;
                return row;
            });
            if(resynced === 'moved') return false;
            tip = resynced;
            getLogger().warn('Resynced decoder catch-up cursor from ' + oldCursor +
                ' to committed tip ' + dbTip + ' before checking range continuity');
        } else {
            tip = await this.db.getBlockHashRow(dbTip, null, { rethrow: true });
        }
        let state = await decoderLinkState(joinRow, tables.index_transactions, tip && tip.block_hash, this.db);
        if(state === 'unresolved'){
            throw new Error('Decoder catch-up join block ' + sinceBlock + ' parent or committed tip ' + dbTip +
                ' hash is unresolved; aborting this pass to retry');
        }
        if(this.lastAppliedBlock !== dbTip) return false;
        if(state !== 'broken') return false;
        getLogger().error('Chain continuity error (decoder): catch-up block ' + sinceBlock +
            ' does not build on the committed tip ' + dbTip + '; rewinding the orphaned tip before applying');
        const generation = this._reorgGeneration;
        await this.handleReorg({ block_index: dbTip }, undefined, dbTip);
        this._catchUpPending = true;
        // The cursor resync above can leave the rewound cursor equal to the value the
        // runner captured, which reads as no progress; a landed rollback is progress, a
        // refused one is not and must still end the loop.
        if(this._reorgGeneration !== generation) this._catchUpTipMoved = true;
        return true;
    }

    refuseLiveBlockOnEmptyReplica(event){
        let blockIndex = event.block_index;

        // Refuse a live block above genesis when the replica has no committed tip.
        // start() bootstraps before live-follow, so this state means bootstrap is
        // skipped or fails without establishing a tip.

        // Allow block_index 0 as the only legitimate from-empty application.
        if(this.lastAppliedBlock !== null || blockIndex <= 0) return null;

        // Applying here leaves every lower block missing because the duplicate,
        // continuity, and fork guards only run after a tip exists.
        // Rebuild from the source instead of orphaning the lower blocks.

        // Trigger catch-up at the incoming height so the source can fill the replica.
        getLogger().error('Refusing to apply block ' + blockIndex + ' onto an empty replica (' +
            this.chain + '/' + this.network + '/' + this.dbType + '). Bootstrap did not complete; ' +
            'triggering catch-up instead of orphaning blocks below it');
        return { completion: this.incrementalCatchUp(blockIndex) };
    }

    handleDecoderHeadDuplicate(event, sourceIndex){
        let blockIndex = event.block_index;

        // Treat a different hash at the committed tip as a short reorg that the live
        // stream does not report. A silent skip pins the replica to the orphaned tip.
        // The next block's previous-hash link catches a fork with no tip re-delivery.

        // Match the indexer's head-fork protection through the decoder's block hash.
        if(blockIndex !== this.lastAppliedBlock ||
           !this.decoderBlockHashesMismatch(event, this.lastHashes)) return null;

        getLogger().error('Chain continuity error (decoder): fork at head block ' + blockIndex +
            '; stored block_hash ' + this.lastHashes.block_hash +
            ' != incoming ' + event.block_hash + '; rewinding the orphaned tip and catching up ' +
            'once the source quorum agrees');
        if(sourceIndex === undefined || sourceIndex === null) return this.rewindForkedHead(blockIndex);
        return this.handleSourceReorg({ type: 'reorg', block_index: blockIndex }, sourceIndex, true);
    }

    handleIndexerHeadDuplicate(event, sourceIndex){
        let blockIndex = event.block_index;

        if(blockIndex !== this.lastAppliedBlock || !this.lastHashes) return null;

        // Indexer events carry no block_hash, so compare the block row (three hashes, block_time,
        // state_hash): an action-free replacement hashes the same. A mismatch identifies a
        // one-block reorg across a socket drop; null fields supply no evidence.
        if(!this.indexerBlockRowMismatch(event, this.lastHashes)) return null;

        // Rewind before catch-up so the orphaned predecessor cannot enter local hash
        // recomputation. Matching duplicates remain silent skips.
        // Route both database types through the same rollback and catch-up sequence.
        // A source's re-delivered forked head claims what its reorg report claims, so it
        // votes through the same gate; an internal re-delivery (no source) rewinds at once.
        getLogger().error('Chain continuity error (indexer): fork at head block ' + blockIndex +
            '; stored block row (hashes, block_time or state_hash) != incoming; rewinding the orphaned tip and catching up ' +
            'once the source quorum agrees');
        if(sourceIndex === undefined || sourceIndex === null) return this.rewindForkedHead(blockIndex);
        return this.handleSourceReorg({ type: 'reorg', block_index: blockIndex }, sourceIndex, true);
    }

    indexerBlockHashesMismatch(event, stored){
        if(!stored) return false;
        return ['ledger_hash', 'actions_hash', 'contract_hash'].some(field =>
            event[field] != null && stored[field] != null && event[field] !== stored[field]);
    }

    decoderBlockHashesMismatch(event, stored){
        return !!(stored && event.block_hash != null && stored.block_hash != null &&
            event.block_hash !== stored.block_hash);
    }

    // A replacement block can carry the same three chained hashes yet differ in the
    // block row itself, so the head and below-tip indexer comparisons also check the
    // block time and the state hash. A null on either side is no evidence.
    indexerBlockRowMismatch(event, stored){
        if(this.indexerBlockHashesMismatch(event, stored)) return true;
        if(event.state_hash != null && stored.state_hash != null &&
           event.state_hash !== stored.state_hash) return true;
        if(event.block_time == null || stored.block_time == null) return false;
        return String(event.block_time) !== String(stored.block_time);
    }

    async handleBelowTipDuplicate(event, sourceIndex){
        let blockIndex = event.block_index;
        let stored = await this.db.getBlockHashRow(blockIndex, null, { rethrow: true });
        if(!stored) return;
        let mismatch = this.dbType === 'decoder'
            ? this.decoderBlockHashesMismatch(event, stored)
            : this.indexerBlockRowMismatch(event, stored);
        if(!mismatch) return;
        getLogger().error('Chain continuity error (' + this.dbType + '): replaced block ' +
            blockIndex + ' below committed tip ' + this.lastAppliedBlock +
            '; rewinding the orphaned range once the source quorum agrees');
        if(sourceIndex === undefined || sourceIndex === null) return this.rewindForkedHead(blockIndex);
        return this.handleSourceReorg({ type: 'reorg', block_index: blockIndex }, sourceIndex, true);
    }

    handlePreviouslyAppliedBlock(event, sourceIndex){
        let blockIndex = event.block_index;
        if(this.lastAppliedBlock === null || blockIndex > this.lastAppliedBlock) return null;

        // Fork-check every re-delivered height at or below the tip. The head uses
        // cached hashes; older heights read their stored row. Matching duplicates
        // and rows with no comparable hash evidence remain silent skips.
        let completion = null;
        if(blockIndex < this.lastAppliedBlock){
            completion = this.handleBelowTipDuplicate(event, sourceIndex);
        } else if(this.dbType === 'decoder'){
            completion = this.handleDecoderHeadDuplicate(event, sourceIndex);
        } else if(this.dbType === 'indexer'){
            completion = this.handleIndexerHeadDuplicate(event, sourceIndex);
        }
        return { completion };
    }

    handleIndexerBlockContinuity(event){
        let continuity = this.hashVerifier.verifyChainContinuity(
            this.lastAppliedBlock, this.lastHashes, event
        );
        if(continuity.valid) return null;

        // Treat ordinary trailing-tip lag as an informational gap; the separate head
        // duplicate check reports a genuine head fork as an error.
        // Catch up from the first height after the committed tip.
        this.logGap('Catch-up lag (indexer): ' + continuity.reason);
        return { completion: this.incrementalCatchUp(this.lastAppliedBlock + 1) };
    }

    handleDecoderBlockGap(event){
        let blockIndex = event.block_index;
        if(blockIndex <= this.lastAppliedBlock + 1) return null;

        // Detect dropped decoder blocks even though decoder rows have no synthetic
        // chain hashes for the indexer continuity verifier.
        // Catch up before applying the incoming block over the missing range.
        this.logGap('Block gap detected (decoder): local=' + this.lastAppliedBlock + ' incoming=' + blockIndex);
        return { completion: this.incrementalCatchUp(this.lastAppliedBlock + 1) };
    }

    recordPendingBlockHash(event, sourceIndex){
        let blockIndex = event.block_index;

        // Record the current source's chain-of-state tuple for this height.
        // Keep each source's report available until quorum resolves or times out.
        // Replace a source's earlier report when the same height arrives again.
        if(!this.pendingHashes.has(blockIndex)) this.pendingHashes.set(blockIndex, {});
        this.pendingHashes.get(blockIndex)[sourceIndex] = {
            ledger_hash: event.ledger_hash,
            actions_hash: event.actions_hash,
            contract_hash: event.contract_hash,
            state_hash: event.state_hash,
            // Keep the payload so a quorum can apply the report that carries a state_hash.
            event: event
        };
        return this.pendingHashes.get(blockIndex);
    }

    tallyPendingBlockHashes(pending){
        // Group reported, non-evicted sources by vote key (see voteKey).
        // Count only active reports when deciding whether every source has answered.
        let active = Object.keys(pending).map(Number).filter(idx => !this._evictedSources.has(idx));
        let baseStates = new Map(); // baseKey -> Set of the non-null state hashes reported
        for(let idx of active){
            let base = this.baseTupleKey(pending[idx]);
            if(!baseStates.has(base)) baseStates.set(base, new Set());
            if(pending[idx] && pending[idx].state_hash != null) baseStates.get(base).add(pending[idx].state_hash);
        }
        let groups = new Map(); // voteKey -> [sourceIndex...]
        let abstain = new Set(); // keys of null reports beside a real state_hash split
        for(let idx of active){
            let key = this.voteKey(pending[idx], baseStates);
            if(!groups.has(key)) groups.set(key, []);
            groups.get(key).push(idx);
            if(pending[idx] && pending[idx].state_hash == null && baseStates.get(this.baseTupleKey(pending[idx])).size > 1)
                abstain.add(key);
        }
        return { groups, reportedCount: active.length, baseStates, abstain };
    }

    // The payload to apply for an accepted group: the given event, unless it carries no
    // state_hash and a member's does, so the apply-time state_hash check still runs.
    // Never copy a state_hash across payloads: a burst payload's rows are tip-state.
    checkableGroupEvent(pending, members, event){
        if(event.state_hash != null) return event;
        for(let idx of members){
            let report = pending[idx];
            if(report && report.event && report.event.state_hash != null) return report.event;
        }
        return event;
    }

    acceptBlockQuorum(blockIndex, pending, currentKey, currentGroup, tally){
        // Strike every reported dissenter and record the applied majority.
        // Never strike an abstaining null report: it carries no state evidence.
        // Clear pending confirmation state and cancel its liveness timer.
        for(let idxStr of Object.keys(pending)){
            let idx = Number(idxStr);
            if(this._evictedSources.has(idx)) continue;
            let key = this.voteKey(pending[idxStr], tally.baseStates);
            if(key !== currentKey && !tally.abstain.has(key)) this.strikeSource(idx, blockIndex);
        }
        this._lastSourcesAgreeing = currentGroup.length;
        let applied = this.checkableGroupEvent(pending, currentGroup, pending[currentGroup[0]].event);
        this._appliedQuorums.set(blockIndex, {
            members: currentGroup.slice(),
            row: {
                ledger_hash: applied.ledger_hash, actions_hash: applied.actions_hash,
                contract_hash: applied.contract_hash, state_hash: applied.state_hash,
                block_time: applied.block_time
            }
        });
        for(let height of this._appliedQuorums.keys()){
            if(height <= blockIndex - APPLIED_QUORUM_MEMORY) this._appliedQuorums.delete(height);
        }
        this.pendingHashes.delete(blockIndex);
        this._strictConfirmPending.delete(blockIndex);
        let timer = this._applyTimers.get(blockIndex);
        if(timer){ clearTimeout(timer); this._applyTimers.delete(blockIndex); }

        // Continue to block application only after confirmation state is cleared.
    }

    rejectBlockWithoutQuorum(blockIndex, groups){
        // Reject a contested block when every active source reports and no group reaches
        // quorum, or the quorum timeout finds conflicting reports: the true payload is unknown.
        // Clear the pending confirmation state before halting or logging the split.
        this.pendingHashes.delete(blockIndex);
        this._strictConfirmPending.delete(blockIndex);
        let timer = this._applyTimers.get(blockIndex);
        if(timer){ clearTimeout(timer); this._applyTimers.delete(blockIndex); }
        let summary = [...groups.entries()].map(([key, sources]) => ({
            hash: key,
            sources: sources.map(index => this.sources[index])
        }));

        // Halt fail-closed when divergence handling is enabled.
        if(this.config['HALT_ON_DIVERGENCE']){
            return this.haltOnDivergence(blockIndex, summary,
                [...groups.values()].reduce((all, sources) => all.concat(sources.map(index => this.sources[index])), []),
                'no-source-quorum');
        }

        // Strict log-only mode must keep the contested height gated from the
        // single-source catch-up path until a later live quorum clears it.
        if(this.config['HASH_CONFIRM_STRICT']) this._strictConfirmPending.add(blockIndex);
        let strictSuffix = this.config['HASH_CONFIRM_STRICT']
            ? '; blocking single-source catch-up until cross-source quorum or operator intervention'
            : '';
        getLogger().error('NO-QUORUM ALERT: sources split with no majority at block ' + blockIndex +
            '; not applying (HALT_ON_DIVERGENCE=false, log-only)' + strictSuffix);
        getLogger().error(util.format('groups:', JSON.stringify(summary)));
        return null;
    }

    dropStaleBlockQuorumTimeout(blockIndex, reorgGeneration){
        if(!this.pendingHashes.has(blockIndex)) return false;
        if(reorgGeneration === this._reorgGeneration && this.lastAppliedBlock !== null &&
           blockIndex === this.lastAppliedBlock + 1) return false;
        getLogger().warn('Dropping stale cross-source quorum timeout for block ' + blockIndex +
            ' at applied tip ' + this.lastAppliedBlock);
        this.pendingHashes.delete(blockIndex);
        this._strictConfirmPending.delete(blockIndex);
        return true;
    }

    async handleBlockQuorumTimeout(event, reorgGeneration){
        let blockIndex = event.block_index;
        if(this._stopping) return;
        this._applyTimers.delete(blockIndex);
        if(this.dropStaleBlockQuorumTimeout(blockIndex, reorgGeneration) ||
           !this.pendingHashes.has(blockIndex)) return;
        if(this.config['HASH_CONFIRM_STRICT']){
            getLogger().error('STRICT: Cross-source quorum timeout for block ' + blockIndex +
                ', rejecting and blocking single-source catch-up (HASH_CONFIRM_STRICT=true)');
            this._strictConfirmPending.add(blockIndex);
            return;
        }
        let pending = this.pendingHashes.get(blockIndex);
        let { groups, baseStates } = this.tallyPendingBlockHashes(pending);
        let heldKey = this.voteKey(event, baseStates);
        if(groups.size > 1){
            getLogger().error('Cross-source quorum timeout for block ' + blockIndex +
                ' with conflicting source reports; rejecting instead of applying the first arrival');
            try {
                await this.rejectBlockWithoutQuorum(blockIndex, groups);
            } catch(e){
                getLogger().error(util.format('Error rejecting block ' + blockIndex +
                    ' after cross-source timeout:', e));
            }
            return;
        }
        if(!groups.has(heldKey)){
            getLogger().error('Cross-source quorum timeout for block ' + blockIndex +
                ': the held report is no longer an active source\'s; not applying it');
            this.pendingHashes.delete(blockIndex);
            return;
        }
        getLogger().info('Cross-source quorum timeout for block ' + blockIndex +
            ', applying the uncontested report');
        try {
            await this.applyBlockEvent(this.checkableGroupEvent(pending, groups.get(heldKey), event),
                { reorgGeneration });
        } catch(e){
            getLogger().error(util.format('Error applying block ' + blockIndex +
                ' after cross-source timeout:', e));
        }
        this.pendingHashes.delete(blockIndex);
    }

    // Arm one liveness fallback while another source is silent or slow.
    armBlockQuorumTimer(event){
        if(this._stopping) return;
        let blockIndex = event.block_index;
        if(this._applyTimers.has(blockIndex)) return;
        const reorgGeneration = this._reorgGeneration;
        let timer = setTimeout(() => this.handleBlockQuorumTimeout(event, reorgGeneration),
            this.config['HASH_CONFIRM_TIMEOUT']);
        this._applyTimers.set(blockIndex, timer);
    }

    handleBlockQuorum(event, sourceIndex){
        // Require tuple quorum only for a multi-source indexer with hash verification.
        // Keep decoder, disabled-verification, and single-source application direct.
        // Preserve the two-source unanimous case and larger-set majority behavior.
        if(!this.sourceQuorumActive()) return null;

        // Ignore an evicted source's in-flight delivery.
        // Exclude decoder and single-source paths because they need no tuple quorum.
        if(this._evictedSources.has(sourceIndex)) return {};

        let blockIndex = event.block_index;
        let pending = this.recordPendingBlockHash(event, sourceIndex);
        let tally = this.tallyPendingBlockHashes(pending);
        let { groups, reportedCount } = tally;

        // Gate application on the current arrival's group so the accepted tuple always
        // belongs to the payload held by this call. The majority winner is unique.
        // Strike dissenters only after the current tuple reaches the effective quorum.
        let currentKey = this.voteKey(pending[sourceIndex], tally.baseStates);
        let currentGroup = groups.get(currentKey) || [];
        if(!tally.abstain.has(currentKey) && currentGroup.length >= this.effectiveQuorum()){
            this.acceptBlockQuorum(blockIndex, pending, currentKey, currentGroup, tally);
            let applyEvent = this.checkableGroupEvent(pending, currentGroup, event);
            return applyEvent === event ? null : { applyEvent };
        }
        if(reportedCount >= this.activeSourceCount()){
            return { completion: this.rejectBlockWithoutQuorum(blockIndex, groups) };
        }
        // Wait when more active reports can still produce a quorum.
        this.armBlockQuorumTimer(event);
        return {};
    }

    async handleBlock(event, sourceIndex){
        let action = this.refuseLiveBlockOnEmptyReplica(event);
        if(action){
            if(action.completion) await action.completion;
            return;
        }

        action = this.handlePreviouslyAppliedBlock(event, sourceIndex);
        if(action){
            if(action.completion) await action.completion;
            return;
        }

        if(this.lastAppliedBlock !== null){
            action = this.dbType === 'indexer' ? this.handleIndexerBlockContinuity(event) :
                this.handleDecoderBlockGap(event);
            if(action){
                if(action.completion) await action.completion;
                return;
            }
            if(this.dbType !== 'indexer' && await this.decoderTipReplaced(event)){
                getLogger().error('Chain continuity error (decoder): previous-hash mismatch at block ' + event.block_index +
                    '; the committed tip ' + this.lastAppliedBlock + ' was replaced by a reorg this replica missed; ' +
                    'rewinding the orphaned tip and catching up');
                if(sourceIndex === undefined || sourceIndex === null)
                    await this.rewindForkedHead(this.lastAppliedBlock);
                else
                    await this.handleSourceReorg({ type: 'reorg', block_index: this.lastAppliedBlock },
                        sourceIndex, true);
                return;
            }
        }

        action = this.handleBlockQuorum(event, sourceIndex);
        // Apply the group member's payload the quorum chose when it is not this arrival's.
        if(action && action.applyEvent){
            await this.applyBlockEvent(action.applyEvent);
            return;
        }
        if(action){
            if(action.completion) await action.completion;
            return;
        }
        await this.applyBlockEvent(event);
    }

    // The trainActivation block of the signed release manifest this follower was
    // installed from. The carrier ships the manifest and this component ships the
    // vendored TRAIN_ACTIVATION map, which is exactly why the comparison is worth
    // making: a partial upgrade (new carrier, stale sync image) is the shape a
    // post-launch MAJOR train forks in, and it is invisible to every per-feature
    // flag day. Resolved from config RELEASE_MANIFEST_PATH when the deployment sets
    // one, otherwise from the carrier's copy beside this checkout. NO manifest is
    // not a fault and not a halt: nothing then names a rule set, which is the honest
    // reading of an install that has no manifest to require one. A manifest that
    // exists and cannot be read or parsed is reported as malformed, which
    // evaluateTrainActivation halts on fail-closed.
    resolveTrainActivationRequirement(){
        if(this._trainActivationRequired !== undefined) return this._trainActivationRequired;
        let candidates = [];
        if(this.config && this.config['RELEASE_MANIFEST_PATH'])
            candidates.push(String(this.config['RELEASE_MANIFEST_PATH']));
        candidates.push(path.join(__dirname, '../../../xchain-node/src/release-manifest.json'));
        for(const file of candidates){
            let raw;
            try {
                if(!fs.existsSync(file)) continue;
                raw = fs.readFileSync(file, 'utf8');
            } catch(e){
                // Present but unreadable. Do NOT cache: a permissions fix or a
                // completed atomic rename should be picked up on the next apply.
                return { malformed: 'release manifest at ' + file + ' could not be read (' + (e && e.message) + ')' };
            }
            let parsed;
            try { parsed = JSON.parse(raw); }
            catch(e){ return { malformed: 'release manifest at ' + file + ' is not valid JSON' }; }
            this._trainActivationRequired = trainActivation.readManifestTrainActivation(parsed);
            return this._trainActivationRequired;
        }
        this._trainActivationRequired = null;
        return null;
    }

    // Pre-apply platform-train gate. `blockIndex` is the block about to be applied
    // on the live path, or the TIP of a snapshot range on the bootstrap and catch-up
    // paths: a range lands in one transaction, so if any block in it is at or above
    // the boundary the whole range is refused. Returns true when the follower halted
    // (the caller must stop without applying), false when it may apply. Also keeps
    // this.trainActivation current for /status, which is how the halt is announced
    // BEFORE it fires: the `pending` verdict is published from the moment the
    // manifest names an unimplemented rule set, not at the boundary.
    //
    // The clock is the BTC height, which on a BTC follower is the block index itself.
    // Off BTC there is no BTC height in this path, so null is passed and the gate
    // treats an unimplemented requirement as fail-closed (see the header of
    // src/consensus/gates/train_gate.js). The halt rides haltOnDivergence so it is durable in
    // sync_halt, re-read by start(), and cleared only by an operator, exactly like a
    // divergence halt: a follower that forgot the halt across a restart would apply
    // the forked block. Never throws into the apply path: a fault in the gate itself
    // halts, because a gate that cannot decide must not wave the block through.
    async checkTrainActivation(blockIndex){
        let verdict;
        try {
            verdict = trainActivation.evaluateTrainActivation({
                height:   (this.coinTicker === 'BTC') ? blockIndex : null,
                network:  this.network,
                required: this.resolveTrainActivationRequirement()
            });
        } catch(e){
            verdict = {
                status: 'halt', activeRuleSet: null, requiredRuleSet: null, requiredAtHeight: null,
                network: this.network, height: blockIndex, classification: null,
                reason: 'train_activation: the activation gate itself failed to evaluate (' +
                        (e && e.message) + '); refusing to advance'
            };
        }
        this.trainActivation = verdict;

        if(verdict.status === 'clear') return false;

        if(verdict.status === 'pending'){
            // Loud on the transition, then periodic, so the announcement cannot be
            // missed and cannot drown the log during a long rolling-upgrade window.
            if((this._trainActivationLogTick++ % 60) === 0)
                getLogger().error('ClientSync: TRAIN ACTIVATION PENDING for ' + this.chain + '/' + this.network +
                    '/' + this.dbType + ' - ' + verdict.reason);
            return false;
        }

        // The mismatch record carries the machine-readable fields plus the prose so
        // /status (haltInfo) and sync_halt name the missing rule set and the height
        // without a log lookup.
        await this.haltOnDivergence(blockIndex, [{
            field:     'rule_set',
            required:  verdict.requiredRuleSet,
            at_height: verdict.requiredAtHeight,
            network:   verdict.network,
            height:    verdict.height,
            reason:    verdict.reason
        }], [], 'train-activation');
        return true;
    }

    getTrainActivation(){ return this.trainActivation; }

    // Durable HALT on a confirmed cross-source consensus divergence. Two honest
    // sources committed different ledger/actions/contract hashes for the SAME
    // block: one is on a forked/Byzantine chain. We must NOT pick one and apply
    // it (that risks replicating a forked chain), and must NOT silently stall.
    // Stop applying, record the halt durably (survives restart), and alert loudly
    // until an operator investigates and clears it. The platform-train gate
    // (checkTrainActivation) halts through here too, so every halt shares one
    // marker, one startup check and one operator clear.
    async haltOnDivergence(blockIndex, mismatches, sources, reason){
        if(this._halted) return; // already halted
        this._halted = buildDivergenceHalt(blockIndex, mismatches, sources, reason);
        await this.persistHalt(this._halted);
        logDivergenceHalt(this, blockIndex, mismatches, sources);
        stopDivergenceApply(this);
    }

    // Recompute a block's consensus hashes from the replica's raw rows and compare
    // to the committed hashes (carried in the live block event, or read locally).
    // Returns an array of mismatches [{field, computed, committed}] or null on a
    // clean match. Indexer-only (decoder has no synthetic chain hashes).
    //
    // A recompute ERROR (transient DB hiccup, schema gap) is logged loudly and
    // never halts: a local infrastructure fault must not fork this validator off
    // the chain (halts are reserved for genuine DATA divergence). Callers that
    // pass opts.holdTip (the live block path) get the error rethrown so the tip
    // stays put for redelivery, the same as a state_hash read error; the default
    // returns null. Bulk-range callers (bootstrap terminal, each block of a catch-up
    // range or of the re-verified tail) pass opts.failClosed instead: there the
    // recompute is the ONLY verification of the applied block (the join recompute is what catches a
    // disconnect-spanning reorg stitched onto an orphaned tip), so an error is
    // retried briefly and then THROWN for the caller to halt on.
    async verifyRecompute(event, committedOverride, opts = {}){
        if(this.dbType !== 'indexer') return null;
        // Truncated-replica join block: `base` has no in-replica `base-1`
        // predecessor, so its chained previous_hash cannot be reproduced and a
        // recompute would false-HALT. Its committed hashes arrived verbatim in the
        // bootstrap snapshot; every block > base still recomputes normally (folds a
        // present predecessor). Skip ONLY this one block. null replica (full
        // history) leaves _bootstrapBase null and never matches.
        if(this._bootstrapBase !== null && event && event.block_index === this._bootstrapBase){
            return null;
        }
        let computed;
        let attempts = opts.failClosed ? 3 : 1;
        for(let attempt = 1; attempt <= attempts; attempt++){
            try {
                // Pass the ticker: the state_key collation gate is keyed '<TICKER>:<network>'
                // as the source indexer keys it, and the full name misses it (reads OFF).
                computed = await this.blockHasher.computeBlockHashes(event.block_index, this.network, this.coinTicker);
                break;
            } catch(e){
                if(attempt < attempts){
                    getLogger().error(util.format('Recompute verification errored at block %s (attempt %s/%s, retrying):',
                        (event && event.block_index), attempt, attempts, e));
                    await this.util.sleep(1000 * attempt);
                    continue;
                }
                if(opts.failClosed) throw e;
                getLogger().error(util.format('Recompute verification errored at block %s (not halting; the block stays unverified):',
                    (event && event.block_index), e));
                if(opts.recordUnverified) await this.recordSyncStateCounter('unverified_recompute', event && event.block_index);
                if(opts.holdTip) throw e;
                return null;
            }
        }
        let committed = committedOverride || {
            ledger_hash:   event.ledger_hash,
            actions_hash:  event.actions_hash,
            contract_hash: event.contract_hash
        };
        let mismatches = [];
        ['ledger_hash','actions_hash','contract_hash'].forEach(f => {
            if(computed[f] !== committed[f])
                mismatches.push({ field: f, computed: computed[f], committed: committed[f] });
        });
        return mismatches.length ? mismatches : null;
    }

    // Fail-CLOSED recompute of the bootstrapFromHeight terminal block. Returns true
    // when it halted (caller must stop), false when the block verified or its
    // committed hash is not yet resolvable (NULL ledger_hash / missing row, the
    // skip the lookup re-page minimizes).
    async verifyRangeBoundary(blockIndex){
        return await this.recomputeCommittedBlock(blockIndex) === 'halted';
    }

    // Recompute one committed block and record the halt its result calls for. Returns
    // 'ok', 'halted' (durable halt recorded), 'unresolved' (no row or NULL ledger_hash),
    // or 'held' (the stored-tip state_hash could not be computed this time).
    async recomputeCommittedBlock(blockIndex, opts){
        let result = await this.evaluateCommittedBlock(blockIndex, opts);
        if(result.verdict !== 'halt') return result.verdict;
        await this.haltOnDivergence(blockIndex, result.mismatches, this.sources.slice(0, 1), result.reason);
        return 'halted';
    }

    // Recompute one committed block against its own stored hashes without acting on the
    // result: { verdict: 'ok' | 'unresolved' | 'held' | 'halt', reason, mismatches }.
    // A committed-hash READ error or a recompute error that survives the retries is a
    // 'halt' verdict, like a mismatch: for a bulk-applied block (bootstrap terminal,
    // every block of a catch-up range or of a re-verified tail) this recompute is the
    // only verification, so an unverifiable block must not be served. With
    // opts.atTip, the block is the stored tip and its stored state_hash is checked too.
    async evaluateCommittedBlock(blockIndex, opts = {}){
        let read = await this.readCommittedHashRow(blockIndex);
        if(read.error){
            return { verdict: 'halt', reason: 'boundary-read-error',
                mismatches: [{ field: 'boundary_hash_read_error', computed: null, committed: read.error }] };
        }
        let committed = read.row;
        if(!(committed && committed.ledger_hash)) return { verdict: 'unresolved' };
        let mismatches;
        try {
            mismatches = await this.verifyRecompute({ block_index: blockIndex }, {
                ledger_hash:   committed.ledger_hash,
                actions_hash:  committed.actions_hash,
                contract_hash: committed.contract_hash
            }, { failClosed: true });
        } catch(e){
            return { verdict: 'halt', reason: 'recompute-error',
                mismatches: [{ field: 'recompute_error', computed: null, committed: String((e && e.message) || e) }] };
        }
        if(mismatches) return { verdict: 'halt', reason: 'local-recompute-divergence', mismatches };
        if(opts.atTip) return await this.evaluateStoredStateHash(blockIndex, committed.state_hash);
        return { verdict: 'ok' };
    }

    // Read the committed hash row FAIL-CLOSED: { row } (null when absent) or { error }.
    // getBlockHashRow's default is fail-soft (doQuery collapses a non-transactional
    // query error into [], then null), and null here means "not yet resolvable". A
    // transient DB fault read that way would skip the only verification of a
    // bulk-applied block, and the join recompute is what catches a disconnect-spanning
    // reorg stitched onto an orphaned tip. { rethrow: true } separates a failed read
    // from a genuinely absent row; the read is retried before it counts as an error.
    async readCommittedHashRow(blockIndex){
        let readAttempts = 3;
        for(let attempt = 1; ; attempt++){
            try {
                return { row: await this.db.getBlockHashRow(blockIndex, null, { rethrow: true }) };
            } catch(e){
                if(attempt >= readAttempts) return { error: String((e && e.message) || e) };
                getLogger().error('Boundary hash read errored at block ' + blockIndex +
                    ' (attempt ' + attempt + '/' + readAttempts + ', retrying): ' +
                    ((e && e.message) ? e.message : e));
                await this.util.sleep(1000 * attempt);
            }
        }
    }

    // The stored-tip half of the live state_hash gate. The state_hash covers rows that
    // later blocks mutate in place, so it is recomputable only while its block is the
    // stored tip (see BlockHasher.computeStateHashPreimage); that is the block a live
    // state-hash halt leaves on top. Skipped when VERIFY_STATE_HASH is off or the block
    // carries no stored state_hash. A compute error is 'held' (no halt, no advance),
    // as the live path holds its tip on one.
    async evaluateStoredStateHash(blockIndex, stored){
        if(this.dbType !== 'indexer' || this.config['VERIFY_STATE_HASH'] === false || stored == null)
            return { verdict: 'ok' };
        let mismatch;
        try { mismatch = await this.stateHashMismatch({ block_index: blockIndex }, stored); }
        catch(e){
            getLogger().error(util.format('state_hash recompute errored at stored tip ' + blockIndex + ' of ' +
                this.replicaLabel() + ' (holding, not halting):', e));
            return { verdict: 'held' };
        }
        return mismatch ? { verdict: 'halt', reason: 'state-hash-divergence', mismatches: [mismatch] } : { verdict: 'ok' };
    }

    isHalted(){ return this._halted !== null; }
    getHaltInfo(){ return this._halted; }

    // Returns the truncation join floor (the lowest block this replica holds),
    // or null when the replica holds full history.
    getBootstrapBase(){ return this._bootstrapBase; }

    // True when this replica was seeded from a recent height and therefore
    // cannot answer pre-base history queries.
    isTruncated(){ return typeof this._bootstrapBase === 'number' && this._bootstrapBase > 0; }

    // Whether the live source signal has gone stale: no WS event (block, reorg, or
    // the periodic status heartbeat) within CLIENT_SOURCE_STALE_MS. When true,
    // lastKnownServerBlock can no longer be trusted as the current source tip, so a
    // lag_blocks of 0 may be hiding a silently dropped WebSocket. Returns null (not
    // false) before the first event is seen, where staleness is genuinely unknown.
    isSourceHeightStale(){
        if(this._lastWsEventAt === null) return null;
        return (Date.now() - this._lastWsEventAt) > this.config['CLIENT_SOURCE_STALE_MS'];
    }

    // Record one source's self-reported replication evidence off its status event.
    // A server that predates the fields reports nothing, which stays UNKNOWN here
    // rather than being read as healthy: `undefined` is not `false`.
    recordUpstreamStatus(sourceIndex, event){
        let stale = (typeof event.replica_stale === 'boolean') ? event.replica_stale : null;
        let secondsBehind = (typeof event.replica_seconds_behind === 'number'
                             && Number.isFinite(event.replica_seconds_behind))
                                ? event.replica_seconds_behind : null;
        let sourceHeight = (typeof event.source_block_height === 'number'
                            && Number.isFinite(event.source_block_height))
                               ? event.source_block_height : null;
        this._upstreamStatus.set(sourceIndex, { sourceHeight, stale, secondsBehind });
    }

    // The upstream replication verdict this follower's own /status must carry, so
    // lag_blocks is never read as a clean bill of health for a source whose database
    // said otherwise. Separate from the transport-liveness signal isSourceHeightStale:
    // that one says whether the server is still SPEAKING, this one says whether what it
    // said certifies its data.
    //
    // stale is TRI-STATE, and the third state is the point: null means no connected
    // source has reported the field at all (nothing heard yet, or an older server), which
    // is unknown and must not read as fresh. true means at least one connected source
    // reported its own DB stale; the follower applies from all of them, so any stale
    // source qualifies the row. secondsBehind is the WORST reported lag and sourceHeight
    // the HIGHEST reported upstream DB tip, which is what makes broadcaster-vs-source lag
    // visible on the follower.
    getUpstreamReplicaState(){
        let stale = null, secondsBehind = null, sourceHeight = null;
        for(let [sourceIndex, seen] of this._upstreamStatus){
            if(this._evictedSources.has(sourceIndex)) continue;
            if(seen.stale === true) stale = true;
            else if(seen.stale === false && stale === null) stale = false;
            if(seen.secondsBehind !== null && (secondsBehind === null || seen.secondsBehind > secondsBehind))
                secondsBehind = seen.secondsBehind;
            if(seen.sourceHeight !== null && (sourceHeight === null || seen.sourceHeight > sourceHeight))
                sourceHeight = seen.sourceHeight;
        }
        return { stale, secondsBehind, sourceHeight };
    }

    getReplicaApplyState(){
        if(!this.applier || typeof this.applier.getReplicaApplyState !== 'function')
            return { active: false, stalled: false, seconds: null };
        return this.applier.getReplicaApplyState();
    }

    safeParse(s){ try { return JSON.parse(s); } catch(e){ return s; } }

    // Durable-marker key for this client's truncation join floor. Namespaced by
    // dbType so the indexer and decoder replicas of one chain don't clobber each
    // other (they share neither DB nor floor, but the key space is shared if they
    // ever did).
    bootstrapBaseKey(){ return 'bootstrap_base:' + this.dbType; }

    // Durable record of a full snapshot whose bootstrap cross-check has not finished:
    // {"height": H, "source": i}. Written strictly before the rows are replaced, and only
    // when there is a peer to cross-check against; a restart that finds it at the stored
    // tip re-runs the cross-check the stop skipped.
    snapshotPendingKey(){ return 'snapshot_pending:' + this.dbType; }

    async recordSnapshotPending(height, sourceIndex){
        if(!this.db || typeof this.db.setSyncState !== 'function') return;
        const from = sourceIndex === undefined ? this.primarySourceIndex() : sourceIndex;
        if(!this.bootstrapPeerIndices(from).length) return;
        const value = JSON.stringify({ height, source: Number.isInteger(from) ? from : null });
        if(await this.db.setSyncState(this.snapshotPendingKey(), value, { rethrow: true }) === false)
            throw new Error('snapshot pending record write failed');
    }

    // Fail-soft: a leftover record only re-runs the cross-check on the next start.
    async clearSnapshotPending(){
        if(!this.db || typeof this.db.deleteSyncState !== 'function') return;
        return this.db.deleteSyncState(this.snapshotPendingKey());
    }

    // An operator clear of a halt at a pending snapshot's tip rules on that snapshot's
    // cross-check, which halts there; kept, the record would re-run the check and re-halt
    // on every start. The marker already sits below the snapshot tip, so the next walk
    // still recomputes it. A halt at another height leaves the record, and the cross-check,
    // in place. Fail-soft: a record that cannot be read or removed only re-runs the check.
    async dropSnapshotPendingForClear(halt){
        if(!halt || !this.db || typeof this.db.getSyncState !== 'function') return;
        let pending = null;
        try { pending = JSON.parse(await this.db.getSyncState(this.snapshotPendingKey())); } catch(e){ pending = null; }
        if(!pending || typeof pending !== 'object' || pending.height !== halt.blockIndex) return;
        let dropped = false;
        try { dropped = await this.clearSnapshotPending() !== false; } catch(e){ dropped = false; }
        if(!dropped) getLogger().error('Could not remove the ' + this.snapshotPendingKey() + ' record for ' +
            this.replicaLabel() + '; the next start re-runs its bootstrap cross-check');
    }

    // At startup, before the tail walk. A record at the stored tip means the process
    // stopped after the snapshot committed (or before a same-height one did, where the
    // check is harmless) and before its cross-check finished, so it runs now. A record at
    // another height is a snapshot that never committed. The read is strict: an unreadable
    // record is not an absent one. Returns 'halted' when the cross-check halted (the record
    // stays), else 'ok'. Never raises the marker; the walk after it recomputes the tip.
    async resumeSnapshotCrossCheck(){
        if(!this.db || typeof this.db.getSyncState !== 'function') return 'ok';
        const raw = await this.db.getSyncState(this.snapshotPendingKey(), { rethrow: true });
        if(raw === null || raw === undefined) return 'ok';
        let pending = null;
        try { pending = JSON.parse(raw); } catch(e){ pending = null; }
        if(pending && typeof pending === 'object' && pending.height === this.lastAppliedBlock){
            const known = Number.isInteger(pending.source) && this.activeSourceIndices().includes(pending.source);
            getLogger().warn('Full snapshot at block ' + pending.height + ' of ' + this.replicaLabel() +
                ' committed without a finished bootstrap cross-check; running it before resuming');
            await this.bootstrapVerifySnapshot(known ? pending.source : undefined);
            if(this._halted) return 'halted';
        }
        await this.clearSnapshotPending();
        return 'ok';
    }

    // Persist the truncation join floor durably so it survives a restart. Guarded:
    // the durable store is optional (older db instances / test mocks may not expose
    // it), so a missing setSyncState degrades to in-memory-only behaviour rather
    // than throwing. Fail-soft (the db helper itself swallows persistence errors)
    // unless opts.rethrow asks for a failed write to throw.
    async persistBootstrapBase(base, opts){
        if(base === null || base === undefined) return;
        if(!this.db || typeof this.db.setSyncState !== 'function') return;
        const strict = !!(opts && opts.rethrow);
        const written = await this.db.setSyncState(this.bootstrapBaseKey(), String(base),
            strict ? { rethrow: true } : undefined);
        if(strict && written === false) throw new Error('bootstrap base write failed');
    }

    // Clear the truncation join floor, in-memory and durable. Called after a
    // successful full-history snapshot apply, which restores complete state and
    // makes any prior floor stale. Fail-soft on db instances without the durable
    // store (mirrors persistBootstrapBase): the in-memory reset always happens.
    async clearBootstrapBase(){
        this._bootstrapBase = null;
        if(!this.db || typeof this.db.deleteSyncState !== 'function') return;
        await this.db.deleteSyncState(this.bootstrapBaseKey());
    }

    // Reload the persisted truncation join floor at startup. Only overwrites the
    // in-memory _bootstrapBase when a durable value exists AND the field is not
    // already set (a fresh bootstrap in this same process already set it). A
    // full-history replica never wrote one, so this is a no-op there and the floor
    // stays null (every block recomputes). Guarded for db instances without the
    // durable store. The read is strict: a fault throws instead of reading as an
    // unset floor, which would run a truncated replica as full-history.
    async loadBootstrapBase(){
        if(this._bootstrapBase !== null && this._bootstrapBase !== undefined) return;
        if(!this.db || typeof this.db.getSyncState !== 'function') return;
        let v = await this.db.getSyncState(this.bootstrapBaseKey(), { rethrow: true });
        if(v === null || v === undefined) return;
        let n = Number(v);
        if(Number.isFinite(n)){
            this._bootstrapBase = n;
            getLogger().info('Reloaded truncation join floor _bootstrapBase=' + n + ' for ' +
                this.chain + '/' + this.network + '/' + this.dbType + ' (survives restart)');
        }
    }

    rollbackGuardStateKey(){ return 'rollback_guard:' + this.dbType; }

    rollbackGuardState(){
        return { peak: this.rollbackGuard.peak, low: this.rollbackGuard.low };
    }

    // Throw when the streak is not durable, so applyReorgRollback refuses the rollback
    // (a restart would otherwise forget depth already spent and pass a split rewind).
    async persistRollbackGuardState(){
        if(!this.db || typeof this.db.setSyncState !== 'function') return;
        let saved = await this.db.setSyncState(this.rollbackGuardStateKey(),
            JSON.stringify(this.rollbackGuardState()), { rethrow: true });
        if(saved === false)
            throw new Error('rollback guard state ' + this.rollbackGuardStateKey() +
                ' could not be persisted; refusing to roll back');
    }

    // Resolves to 'ok', 'unreadable' (the read threw) or 'invalid' (a saved row that
    // does not parse to a coherent streak). Neither failure may fall back to an empty
    // streak: that would let a restart forget rollback depth already spent.
    async loadRollbackGuardState(){
        if(!this.db || typeof this.db.getSyncState !== 'function') return 'ok';
        let raw;
        try {
            raw = await this.db.getSyncState(this.rollbackGuardStateKey(), { rethrow: true });
        } catch(e){
            getLogger().error(util.format('rollback guard state read failed:', e));
            return 'unreadable';
        }
        if(raw === null || raw === undefined) return 'ok';
        try {
            const state = JSON.parse(raw);
            if(!Number.isSafeInteger(state.peak) || !Number.isSafeInteger(state.low) ||
               state.peak < 0 || state.low < 0 || state.low > state.peak)
                throw new Error('invalid rollback guard state');
            this.rollbackGuard.peak = state.peak;
            this.rollbackGuard.low = state.low;
        } catch(e){
            getLogger().error(util.format('rollback guard state is invalid:', e));
            return 'invalid';
        }
        return 'ok';
    }

    haltOnRollbackGuardState(reason){
        this._halted = { blockIndex: -1, reason, mismatches: [], sources: [], at: null };
    }

    // Holds startup in a synthetic halt until the guard state reads: an unreadable
    // table retries with backoff and resumes on its own, an invalid saved row waits
    // for an operator clear (which deletes the row).
    async holdForRollbackGuardState(){
        const scope = this.chain + '/' + this.network + '/' + this.dbType;
        let delay = 5000;
        while(this.running){
            const status = await this.loadRollbackGuardState();
            if(status === 'ok' || status === undefined){
                if(this._halted && /^rollback-guard-state-/.test(this._halted.reason)) this._halted = null;
                return 'continue';
            }
            if(status === 'unreadable'){
                if(!this._halted){
                    getLogger().error('rollback guard state unreadable for ' + scope +
                        '; staying HALTED (fail-closed) and retrying until it can be read');
                    this.haltOnRollbackGuardState('rollback-guard-state-unreadable');
                }
                await this.sleepUntilStop(delay);
                delay = Math.min(delay * 2, 60000);
                continue;
            }
            getLogger().error('rollback guard state is invalid for ' + scope +
                '; HALTED until an operator clears it');
            this.haltOnRollbackGuardState('rollback-guard-state-invalid');
            while(this.running && this._halted && this._halted.reason === 'rollback-guard-state-invalid')
                await this.sleepUntilStop(5000);
        }
        return 'stop';
    }

    async resetRollbackGuardState(){
        this.rollbackGuard.reset();
        if(!this.db || typeof this.db.deleteSyncState !== 'function') return;
        await this.db.deleteSyncState(this.rollbackGuardStateKey());
    }

    pendingRewindKey(){ return 'pending_rewind:' + this.dbType; }

    async recordPendingRewind(blockIndex){
        if(!this.db || typeof this.db.setSyncState !== 'function')
            throw new Error('pending rewind durable store is unavailable');
        const saved = await this.db.setSyncState(this.pendingRewindKey(), String(blockIndex), { rethrow: true });
        if(saved === false) throw new Error('pending rewind record write failed');
    }

    async readPendingRewind(){
        if(!this.db || typeof this.db.getSyncState !== 'function') return null;
        const raw = await this.db.getSyncState(this.pendingRewindKey(), { rethrow: true });
        if(raw === null || raw === undefined) return null;
        const blockIndex = Number(raw);
        if(!Number.isSafeInteger(blockIndex) || blockIndex < 0)
            throw new Error('pending rewind record is invalid: ' + String(raw));
        return blockIndex;
    }

    async clearPendingRewind(){
        if(!this.db || typeof this.db.deleteSyncState !== 'function') return false;
        return await this.db.deleteSyncState(this.pendingRewindKey()) !== false;
    }

    async resumePendingRewind(){
        const blockIndex = await this.readPendingRewind();
        if(blockIndex === null) return 'ok';
        getLogger().warn('Recovering the pending reorg rewind to block ' + blockIndex + ' for ' +
            this.replicaLabel() + ' before startup catch-up');
        await this.resetRollbackGuardState();
        await this.rewindRefusedReorgAfterClear(blockIndex);
        return this.isHalted() ? 'halted' : 'ok';
    }

    // Persist an owed max-depth rewind before clearing its halt, then remove the marker
    // only after the rewind and its post-rewind tip read succeed.
    async clearHalt(){
        const wasDurable = this._haltDurable;
        // A halt write still being retried belongs to the halt being cleared.
        this.cancelHaltPersistRetry();
        this._haltDurable = true;
        // A synthetic read-failure state ('halt-state-check-failed' or an unreadable
        // startup guard) says the durable table could not be READ, not that a divergence
        // was adjudicated. Deleting sync_halt from here would destroy a genuine uncleared
        // divergence row, or a halt copy, this process never managed to see, and clearing
        // the stall is the one workaround an operator has, so it is exactly the path that
        // would do it. Drop the in-memory flag only; the hold's own re-read decides what
        // the table actually holds, and a clear never lets startup past an unread guard.
        if(this._halted && UNREAD_STATE_HALTS.has(this._halted.reason)){
            const wasSynthetic = this._halted;
            this._halted = null;
            getLogger().info(wasSynthetic.reason + ' state cleared for ' + this.chain + '/' + this.network +
                '/' + this.dbType + '; durable state left untouched (it was never successfully read)');
            return wasSynthetic;
        }
        if(this._halted && this._halted.reason === 'rollback-guard-state-invalid'){
            const invalid = this._halted;
            await this.resetRollbackGuardState();
            this._halted = null;
            getLogger().info('rollback-guard-state-invalid halt cleared for ' + this.chain + '/' + this.network +
                '/' + this.dbType + '; the saved row was deleted');
            return invalid;
        }
        const was = this.getHaltInfo();
        // Fail closed when either durable write does not land: keep the halt and its copy in force.
        try {
            if(was && was.reason === 'max-rollback-depth-exceeded')
                await this.recordPendingRewind(was.blockIndex);
            await this.db.clearHalt(this.dbType);
        } catch(e){
            this._haltDurable = wasDurable;
            if(wasDurable === false && this._halted) this.scheduleHaltPersistRetry(this._halted, 5000);
            getLogger().error(util.format('clearHalt persistence failed; the halt stays in force:', e));
            throw new Error('halt clear was not persisted, so the halt stays in force; retry the clear: ' +
                ((e && e.message) || String(e)));
        }
        await this.dropPendingHaltCopy();
        await this.dropSnapshotPendingForClear(this._halted);
        if(was && was.reason === 'max-rollback-depth-exceeded')
            await this.resetRollbackGuardState();
        this._halted = null;
        getLogger().info('Divergence halt CLEARED for ' + this.chain + '/' + this.network + '/' + this.dbType +
            (was ? ' (was halted at block ' + was.blockIndex + ')' : ''));
        if(was && was.reason === 'max-rollback-depth-exceeded')
            await this.rewindRefusedReorgAfterClear(was.blockIndex);
        return was;
    }

    // Keep the durable marker through the rewind and post-rewind tip read; preserve any
    // halt the rewind installs, including a renewed max-depth refusal.
    async rewindRefusedReorgAfterClear(blockIndex){
        if(!Number.isSafeInteger(blockIndex) || blockIndex < 0) return;
        getLogger().warn('Re-running the reorg to block ' + blockIndex + ' that the cleared ' +
            'max-rollback-depth-exceeded halt refused for ' + this.replicaLabel());
        try {
            await this.handleReorg({ block_index: blockIndex });
        } catch(e){
            getLogger().error(util.format('Rewind after the max-rollback-depth-exceeded clear failed:', e));
            if(!this.isHalted()) await this.haltForReorgRollbackFailure({ block_index: blockIndex }, e);
            return;
        }
        if(this.isHalted()) return;
        let tip;
        try {
            tip = await this.db.getLastBlock(null, { rethrow: true });
        } catch(e){
            if(!this.isHalted()) await this.haltForReorgRollbackFailure({ block_index: blockIndex }, e);
            return;
        }
        if(tip !== null && Number(tip) >= blockIndex){
            const e = new Error('pending rewind left the replica at block ' + tip);
            if(!this.isHalted()) await this.haltForReorgRollbackFailure({ block_index: blockIndex }, e);
            return;
        }
        if(!await this.clearPendingRewind())
            getLogger().error('Could not remove the ' + this.pendingRewindKey() + ' record for ' +
                this.replicaLabel() + '; the next start rechecks the completed rewind');
    }

    carryUnverifiedRoots(event){
        // Preserve computed roots across retryable verification errors without
        // treating snapshot roots as a live block's commitments.
        let computedRoots = this.applier._lastComputedRoots;
        if(!computedRoots && this._unverifiedRoots
                && this._unverifiedRoots.blockIndex === event.block_index)
            computedRoots = this._unverifiedRoots.roots;
        this._unverifiedRoots = computedRoots
            ? { blockIndex: event.block_index, roots: computedRoots }
            : null;
        return computedRoots;
    }

    addStateHashClassDetails(mismatch, preimage){
        // Record each mutable-state class digest for mismatch diagnosis.
        mismatch.local_classes = classDigests(
            preimage, data => this.util.getDataHash(data));
        for(let detail of mismatch.local_classes){
            getLogger().error('state_hash local class ' + detail.class +
                ': rows=' + (detail.rows === null ? 'n/a' : detail.rows) +
                ' digest=' + detail.digest);
        }
    }

    stateCommitmentDivergence(event, computed){
        // Treat missing required roots as divergence while allowing an omitted
        // state root for catch-up blocks whose stake state is already newer.
        let missing = [];
        if(event.balances_root == null)
            missing.push({ field: 'balances_root', a: null, b: computed.balances_root });
        if(event.block_merkle_root == null)
            missing.push({ field: 'block_merkle_root', a: null, b: computed.block_merkle_root });
        if(missing.length)
            return { mismatches: missing, reason: 'state-commitment-missing' };

        let mismatches = [];
        if(computed.balances_root !== event.balances_root)
            mismatches.push({ field: 'balances_root', a: event.balances_root, b: computed.balances_root });
        if(event.block_merkle_root != null && computed.block_merkle_root !== event.block_merkle_root)
            mismatches.push({ field: 'block_merkle_root', a: event.block_merkle_root, b: computed.block_merkle_root });
        if(event.state_root != null && computed.state_root !== event.state_root)
            mismatches.push({ field: 'state_root', a: event.state_root, b: computed.state_root });
        if(mismatches.length)
            return { mismatches, reason: 'state-commitment-divergence' };
        return null;
    }

    finishAppliedBlock(event){
        // Preserve the cursor/hash pair when delayed work reaches an older block.
        if(this.lastAppliedBlock !== null && event.block_index < this.lastAppliedBlock){
            getLogger().error('Refusing to move applied tip backwards from ' +
                this.lastAppliedBlock + ' to ' + event.block_index);
            return;
        }
        // Advance the verified tip and publish its hashes to local status consumers.
        this._unverifiedRoots     = null;
        this.lastAppliedBlock     = event.block_index;
        this.lastAppliedBlockTime = (typeof event.block_time === 'number') ? event.block_time : null;
        this.scheduleHeartbeat();
        if(this.dbType === 'decoder'){
            this.lastHashes = { block_hash: event.block_hash };
        } else {
            // Same row shape getBlockHashRow loads at startup, so the head-duplicate
            // check sees block_time and state_hash after a live apply too.
            this.lastHashes = {
                ledger_hash: event.ledger_hash,
                actions_hash: event.actions_hash,
                contract_hash: event.contract_hash,
                block_time: event.block_time == null ? null : event.block_time,
                state_hash: event.state_hash == null ? null : event.state_hash
            };
        }
    }

    clearAppliedBlockWork(){
        // Remove pending hashes and fallback timers at or below the verified tip.
        for(let [key] of this.pendingHashes){
            if(key <= this.lastAppliedBlock)
                this.pendingHashes.delete(key);
        }
        for(let [key, timer] of this._applyTimers){
            if(key <= this.lastAppliedBlock){
                clearTimeout(timer);
                this._applyTimers.delete(key);
            }
        }
    }

    pruneBlockWorkAboveTip(){
        if(this.lastAppliedBlock === null) return;
        for(let [key] of this.pendingHashes){
            if(key > this.lastAppliedBlock) this.pendingHashes.delete(key);
        }
        for(let [key, timer] of this._applyTimers){
            if(key > this.lastAppliedBlock){
                clearTimeout(timer);
                this._applyTimers.delete(key);
            }
        }
        // A strict hold above the rolled-back tip guards a report from the orphaned branch;
        // its quorum timer already fired, so nothing else would release it.
        for(let key of [...this._strictConfirmPending]){
            if(key > this.lastAppliedBlock) this._strictConfirmPending.delete(key);
        }
    }

    // Whether the checkpoint-quorum anchor runs for this client's (chain, network): the
    // explicit VERIFY_CHECKPOINT_QUORUM when set, else that key's shipped default.
    checkpointQuorumOn(){
        return checkpointQuorumEnabled(this.config['VERIFY_CHECKPOINT_QUORUM'], this.chain, this.network);
    }

    checkpointQuorumIsDue(){
        // Check whether the verified tip reaches the next checkpoint interval.
        return this.dbType === 'indexer' && this.checkpointQuorumOn()
            && (this.lastAppliedBlock - (this._lastCheckpointVerifyBlock || 0)) >= this.config['CHECKPOINT_VERIFY_INTERVAL'];
    }

    // Run the pinned anchor once an interval of blocks has landed since the last run, so
    // the cadence follows the tip however it advanced (a live block or a catch-up pass).
    async verifyCheckpointQuorumIfDue(){
        if(!this.checkpointQuorumIsDue()) return;
        this._lastCheckpointVerifyBlock = this.lastAppliedBlock;
        await this.verifyCheckpointQuorum();
    }

    // The anchor step of a catch-up pass that applied cleanly. A fault here is logged and
    // kept out of the catch-up failure path, which would read it as a failed download or apply.
    async anchorCheckpointAfterCatchUp(){
        try {
            await this.verifyCheckpointQuorumIfDue();
        } catch(e){
            getLogger().error(util.format('Checkpoint-quorum anchor after catch-up failed:', e));
        }
    }

    // Recompute a live indexer block's state_hash when the event carries one. Returns
    // halted or stale when the caller must stop, false on a current matching result.
    async haltOnLiveStateHashDivergence(event, generation){
        if(this.dbType !== 'indexer' || this.config['VERIFY_STATE_HASH'] === false || event.state_hash == null) return false;
        let mismatch = await this.stateHashMismatch(event, event.state_hash);
        if(this.liveVerificationStale(event, generation)) return 'stale';
        if(!mismatch) return false;
        await this.haltOnDivergence(event.block_index, [mismatch], this.sources.slice(0, 1), 'state-hash-divergence');
        return 'halted';
    }

    // Recompute the state_hash of event.block_index (which must be the stored tip) and
    // compare it to `expected`: null on a match, else the mismatch with the per-class
    // digests logged. A compute error throws.
    async stateHashMismatch(event, expected){
        let delay = activationDelayBlocks(this.chain);
        let localState = await this.blockHasher.computeStateHash(
            event.block_index, (delay === undefined) ? null : delay, gasTickSymbol(), this.network, this.coinTicker);
        if(localState === expected) return null;
        let mismatch = { field: 'state_hash', a: expected, b: localState };
        try {
            let preimage = await this.blockHasher.computeStateHashPreimage(
                event.block_index, (delay === undefined) ? null : delay, gasTickSymbol(), this.network, this.coinTicker);
            this.addStateHashClassDetails(mismatch, preimage);
        } catch(e){
            getLogger().error(util.format('state_hash local class detail failed at block ' + event.block_index + ':', e));
        }
        return mismatch;
    }

    // Apply one live block and verify it; the shutdown drain waits for the whole of it.
    applyBlockEvent(event, opts){
        return this.trackInFlight(this.applyAndVerifyBlock(event, opts));
    }

    // Refuse a live block while committed blocks below it are unverified, until the walk
    // over them passes. In steady state the marker equals the tip and nothing is read.
    async liveBlockBlockedByUnverifiedTail(event){
        if(!this.tracksVerifiedTip() || this.verifiedThroughLastApplied()) return false;
        const healed = await this.healTailLookupsBeforeWalk(this.primarySource(), this.lastAppliedBlock);
        if(healed !== 'ok'){
            if(healed === 'moved'){
                this._catchUpPending = true;
                this._catchUpTipMoved = true;
            }
            getLogger().error('Not applying block ' + (event && event.block_index) + ' to ' + this.replicaLabel() +
                ': tail lookups are not healed' + (this._halted ? ' (halted)' : ' yet'));
            return true;
        }
        if(await this.verifyUnverifiedTail() === 'ok') return false;
        getLogger().error('Not applying block ' + (event && event.block_index) + ' to ' + this.replicaLabel() +
            ': committed blocks below it are not verified' + (this._halted ? ' (halted)' : ' yet'));
        return true;
    }

    applyLiveBlockUnderLock(event, opts){
        return this.withApplyLock(async () => {
            // A halt can land while this block waits on the lock.
            if(this._halted) return { status: 'halted' };
            if(opts && opts.reorgGeneration !== undefined &&
               opts.reorgGeneration !== this._reorgGeneration) return { status: 'reorged' };
            if(this.lastAppliedBlock !== null && event.block_index !== this.lastAppliedBlock + 1)
                return { status: event.block_index <= this.lastAppliedBlock ? 'stale' : 'noncontiguous' };
            let committed = await this.applier.applyBlock(event);
            if(committed === false){
                let dbTip = await this.db.getLastBlock(null, { rethrow: true });
                if(dbTip !== null && Number(dbTip) > Number(event.block_index))
                    return { status: 'stale' };
            }
            // Marked before the lock is released, so a cursor resync that takes the
            // lock next already sees this block's post-commit checks as pending.
            this.markLiveVerify(event.block_index, 1);
            return { status: 'applied', generation: this.rowGeneration() };
        });
    }

    // Committed live blocks whose post-commit checks have not settled (block -> count).
    // While one is pending, "cursor below the stored tip" is a check in progress, not a
    // held block, so the catch-up cursor resync must not publish it.
    markLiveVerify(blockIndex, delta){
        const inFlight = this._liveVerifyInFlight || (this._liveVerifyInFlight = new Map());
        const count = (inFlight.get(blockIndex) || 0) + delta;
        if(count > 0) inFlight.set(blockIndex, count);
        else inFlight.delete(blockIndex);
        if(delta < 0 && this._liveVerifyWaiters && this._liveVerifyWaiters.length){
            this._liveVerifyWaiters = this._liveVerifyWaiters.filter(w => {
                if(this.liveVerifyPendingAtOrBelow(w.height)) return true;
                w.resolve();
                return false;
            });
        }
    }

    // Resolves once no live block at or below `height` has post-commit checks pending.
    waitForLiveVerifyAtOrBelow(height){
        if(!this.liveVerifyPendingAtOrBelow(height)) return Promise.resolve();
        return new Promise(resolve => {
            (this._liveVerifyWaiters || (this._liveVerifyWaiters = [])).push({ height, resolve });
        });
    }

    liveVerifyPendingAtOrBelow(height){
        if(!this._liveVerifyInFlight) return false;
        for(const blockIndex of this._liveVerifyInFlight.keys()){
            if(Number(blockIndex) <= Number(height)) return true;
        }
        return false;
    }

    // True when the locked apply declined the block (nothing was committed).
    logRefusedLiveBlock(event, applyResult){
        applyResult = applyResult.status;
        if(applyResult === 'stale'){
            getLogger().info('Skipping stale live block ' + event.block_index +
                ': a concurrent apply committed a newer stored tip');
            return true;
        }
        if(applyResult === 'halted'){
            const halt = this._halted || {};
            getLogger().error('Refusing live block ' + event.block_index + ': client was HALTED (' +
                halt.reason + ') at block ' + halt.blockIndex + ' while the block waited for the apply lock');
            return true;
        }
        if(applyResult === 'reorged' || applyResult === 'noncontiguous'){
            getLogger().error('Refusing live block ' + event.block_index + ' at applied tip ' +
                this.lastAppliedBlock + ': ' + (applyResult === 'reorged'
                    ? 'a reorg completed while the block was waiting'
                    : 'the block is not contiguous'));
            return true;
        }
        return false;
    }

    liveVerificationStale(event, generation){
        if(!this.rowsChangedSince(generation)) return false;
        getLogger().warn('Rows of ' + this.replicaLabel() + ' changed while live block ' +
            event.block_index + ' was being verified; dropping the result without a verdict');
        if(this._unverifiedRoots && this._unverifiedRoots.blockIndex === event.block_index)
            this._unverifiedRoots = null;
        return true;
    }

    async applyAndVerifyBlock(event, opts){
        // Refuse new blocks while the client is halted on a consensus divergence.
        if(this._halted){
            getLogger().error('Refusing to apply block ' + (event && event.block_index) +
                '; client is HALTED on a consensus divergence at block ' + this._halted.blockIndex);
            return;
        }
        // Check train activation before writing any part of the block.
        if(await this.checkTrainActivation(event.block_index)) return;
        if(await this.liveBlockBlockedByUnverifiedTail(event)) return;
        let applyResult = null;
        try {
            applyResult = await this.applyLiveBlockUnderLock(event, opts);
            if(this.logRefusedLiveBlock(event, applyResult)) return;
            let generation = applyResult.generation;
            let computedRoots = this.carryUnverifiedRoots(event);
            // Every new await in this post-commit sequence needs a generation check
            // before it can halt the client or publish the applied cursor.
            if(this.dbType === 'indexer' && this.config['VERIFY_RECOMPUTE']){
                let mismatches = await this.verifyRecompute(event, null, { recordUnverified: true, holdTip: true });
                if(this.liveVerificationStale(event, generation)) return;
                if(mismatches){
                    await this.haltOnDivergence(event.block_index, mismatches, this.sources.slice(0, 1), 'local-recompute-divergence');
                    return;
                }
            }
            let stateHashOutcome = await this.haltOnLiveStateHashDivergence(event, generation);
            if(stateHashOutcome) return;
            if(this.liveVerificationStale(event, generation)) return;
            if(this.dbType === 'indexer' && this.config['VERIFY_STATE_COMMITMENT'] !== false
                    && !this.isTruncated() && computedRoots){
                let divergence = this.stateCommitmentDivergence(event, computedRoots);
                if(divergence){
                    if(this.liveVerificationStale(event, generation)) return;
                    if(divergence.reason === 'state-commitment-missing')
                        await this.haltOnDivergence(event.block_index, divergence.mismatches, this.sources.slice(0, 1), 'state-commitment-missing');
                    else
                        await this.haltOnDivergence(event.block_index, divergence.mismatches,
                            this.sources.slice(0, 1), 'state-commitment-divergence');
                    return;
                }
            }
            if(this.liveVerificationStale(event, generation)) return;
            this.finishAppliedBlock(event);
            if(this.tracksVerifiedTip()) await this.advanceVerifiedTip(event.block_index, generation);
            this.clearAppliedBlockWork();
            await this.verifyCheckpointQuorumIfDue();
        } catch(e){
            getLogger().error(util.format('Error applying block %s:', event.block_index, e));
            // A committed block whose verification threw is held, not advanced: the
            // verified-tip marker stays below it, so a redelivery, the next catch-up pass
            // or a restart recomputes it before anything builds on it.
            // Heal schema gaps and let later status events drive catch-up.
            await this.healSchemaIfStale(e);
        } finally {
            if(applyResult && applyResult.status === 'applied') this.markLiveVerify(event.block_index, -1);
        }
    }

    // SPV: verify the source's latest signed checkpoint quorum against the pinned validator
    // set and assert its state_root equals the replica's own recomputed root at that height.
    // Inert without a pinned set or checkpoint. Halts on a real quorum or root failure, on a
    // checkpoint for another chain or network, and under strict freshness on a stale anchor.
    // A cycle that throws anchors nothing and counts toward that same freshness bound.
    async verifyCheckpointQuorum(){
        if(this._halted) return;
        let validators = getPinnedValidators(this.chain, this.network);
        if(!validators || !validators.length) return;            // inert: no out-of-band trust root
        // The anchor comes from the out-of-band URL when set, so the audited source cannot withhold it.
        let source = this.config['CHECKPOINT_ANCHOR_URL'] || this.primarySource();
        if(!source) return;
        let outcome;
        try {
            outcome = await this.anchorLatestCheckpoint(source, validators);
        } catch(e){
            getLogger().error(util.format('Checkpoint-quorum anchor: failed for ' + this.chain + '/' +
                this.network + '; anchor not refreshed this cycle and counts toward strict freshness:', e));
            outcome = 'unanchored';
        }
        if(outcome === 'unanchored') await this.enforceVerifiedAnchorFreshness();
    }

    // Run one anchor cycle. 'ahead' means a rootless catch-up inside its one-shot grace.
    async anchorLatestCheckpoint(source, validators){
        let cp = await this.fetchLatestCheckpoint(source);
        if(cp === CHECKPOINT_FETCH_FAILED) return 'unanchored';
        let binding = this.checkpointBindingMismatches(cp);
        if(binding) return this.haltCheckpoint(cp, binding, 'checkpoint-binding-mismatch');
        if(this.checkpointSkipsAnchoring(cp)) return 'unanchored';
        let freshnessMismatches = this.checkpointFreshnessMismatches(cp);
        if(freshnessMismatches) return this.haltCheckpoint(cp, freshnessMismatches, 'checkpoint-freshness-stale');
        if(cp.block_index > this.lastAppliedBlock){
            const pastTip = this.judgeCheckpointPastTip(cp, validators);
            if(pastTip !== 'ahead') return pastTip;
            return this.anchorCheckpointBelowTip(source, validators);
        }
        return this.anchorServedCheckpoint(cp, source, validators);
    }

    async anchorServedCheckpoint(cp, source, validators, missingOutcome){
        const q = this.verifyServedCheckpoint(cp, validators);
        if(!q) return 'unanchored';
        if(!q.valid) return this.anchorByRotation(cp, source);
        // Its committed roots must equal the replica's OWN recomputed roots at that height.
        let cmp = await this.checkpointRootsMatchLocal(cp);
        if(cmp.status === 'missing') return missingOutcome || 'unanchored';
        if(cmp.status === 'mismatch') return this.haltCheckpoint(cp, cmp.mismatches, 'checkpoint-quorum-divergence');
        await this.recordVerifiedCheckpointSeq(cp.checkpoint_seq);
        await this.recordVerifiedCheckpointBlock(cp.block_index);
        getLogger().info('Checkpoint-quorum anchor OK: ' + this.chain + '/' + this.network +
            ' block ' + cp.block_index + ' (seq ' + cp.checkpoint_seq + ', ' + q.validSigs +
            ' valid sigs, weighted=' + q.weighted + ')');
        return 'verified';
    }

    async anchorCheckpointBelowTip(source, validators){
        const tip = this.lastAppliedBlock;
        if(!Number.isSafeInteger(tip) || tip < 0) return 'unanchored';
        const configured = Number(this.config['CHECKPOINT_FRESHNESS_BLOCKS']);
        const width = Math.min(Number.isSafeInteger(configured) && configured > 0 ? configured : 2000, 2000);
        const from = Math.max(0, tip - width + 1);
        const fetched = await this.fetchCheckpointRange(source, from, tip);
        if(fetched.verdict){
            getLogger().warn('Checkpoint-quorum anchor: latest checkpoint is past tip ' + tip +
                ', but no checkpoint in [' + from + ', ' + tip + '] could be anchored (' + fetched.reason + ')');
            return 'unanchored';
        }
        const candidates = fetched.chain.filter(cp => cp && Number.isSafeInteger(cp.block_index) && cp.block_index <= tip);
        if(!candidates.length) return 'unanchored';
        const cp = candidates.reduce((latest, row) => row.block_index > latest.block_index ? row : latest);
        const binding = this.checkpointBindingMismatches(cp);
        if(binding) return this.haltCheckpoint(cp, binding, 'checkpoint-binding-mismatch');
        if(this.checkpointSkipsAnchoring(cp)) return 'unanchored';
        const freshness = this.checkpointFreshnessMismatches(cp);
        if(freshness) return this.haltCheckpoint(cp, freshness, 'checkpoint-freshness-stale');
        // A rootless genuine checkpoint is catch-up only inside the one-shot grace.
        const outcome = await this.anchorServedCheckpoint(cp, source, validators, 'rootless');
        return outcome === 'rootless' ? this.judgeRootlessCatchUp(cp) : outcome;
    }

    // A checkpoint past the tip: 'ahead' when quorum-valid, else 'unanchored' with a warning.
    // No halt, since a rotated signer set cannot be followed until the replica reaches that height.
    judgeCheckpointPastTip(cp, validators){
        const q = this.verifyServedCheckpoint(cp, validators);
        if(!q) return 'unanchored';
        if(q.valid) return 'ahead';
        getLogger().warn('Checkpoint-quorum anchor: served checkpoint past the tip for ' + this.chain + '/' +
            this.network + ' at block ' + cp.block_index + ' (seq ' + cp.checkpoint_seq + ', replica tip ' +
            this.lastAppliedBlock + ') FAILED the pinned quorum (' + this.describeQuorumShortfall(q) +
            '); cannot follow rotation until the replica reaches that height, not anchoring this cycle');
        return 'unanchored';
    }

    // The signature tally of a failed verdict, in the terms that decided it. The stake-weighted
    // regime ignores the count-regime quorum figure verifyCheckpoint also returns, so quoting
    // "n/quorum" there would read as a headcount shortfall when stake decided the verdict.
    describeQuorumShortfall(q){
        if(q.weighted) return q.validSigs + ' valid sigs, stake-weighted quorum not met, weighted=true';
        return q.validSigs + '/' + q.quorum + ' valid sigs, weighted=false';
    }

    // A checkpoint body is source-controlled. Canonicalization rejects malformed
    // supersession fields by throwing, which means this cycle anchored nothing.
    verifyServedCheckpoint(cp, validators){
        try {
            return checkpointVerifier.verifyCheckpoint(cp, validators);
        } catch(e){
            getLogger().warn('Checkpoint-quorum anchor: malformed served checkpoint for ' +
                this.chain + '/' + this.network + ' (' + e.message + '); not anchoring this cycle');
            return null;
        }
    }

    canonicalServedCheckpoint(cp){
        try {
            return checkpointVerifier.canonicalCheckpoint(cp);
        } catch(e){
            getLogger().warn('Checkpoint-quorum anchor: malformed served checkpoint for ' +
                this.chain + '/' + this.network + ' (' + e.message + '); not anchoring this cycle');
            return null;
        }
    }

    // Return the source's /latest body verbatim, or the failure marker after a transport warning.
    async fetchLatestCheckpoint(source){
        try {
            let url = source + '/checkpoint/indexer/' + this.chain + '/' + this.network + '/latest';
            let resp = await axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
            return resp ? resp.data : undefined;
        } catch(e){
            this.warnCheckpointFetchFailure(source, e);
            return CHECKPOINT_FETCH_FAILED;
        }
    }

    // A checkpoint that failed the pinned set: follow validator rotation from the pinned
    // seed, or halt when there is no seed this chain can follow from.
    async anchorByRotation(cp, source){
        let seed = getPinnedCheckpoint(this.chain, this.network);
        // A seed on a chain that cannot follow rotation would wait forever, so it halts like no seed
        if(seed && !this.canFollowRotation()){
            getLogger().error('Checkpoint-quorum anchor: pinned seed for ' + this.chain + '/' + this.network +
                ' is unused, since rotation following is BTC-only; halting as with no seed');
            seed = null;
        }
        if(!seed){
            return this.haltCheckpoint(cp, [{ field: 'checkpoint_quorum', a: 'quorum-signed', b: 'INVALID under pinned set' }],
                'checkpoint-quorum-divergence');
        }
        let r = await this.followCheckpointForward(cp, seed, source);
        let rotationMismatches = await this.processRotationFollow(cp, source, r);
        if(rotationMismatches) return this.haltCheckpoint(cp, rotationMismatches, r.haltReason || 'checkpoint-quorum-divergence');
        return r.verdict === 'ok' ? 'verified' : 'unanchored';
    }

    // Halt at a served checkpoint's height with sources[0] on record, as every anchor halt does.
    async haltCheckpoint(cp, mismatches, reason){
        await this.haltOnDivergence(cp.block_index, mismatches, this.sources.slice(0, 1), reason);
        return 'halted';
    }

    // Strict freshness measured from the newest checkpoint this replica VERIFIED, so a cycle
    // that anchors nothing (withheld, unanchorable or unfetchable) still counts toward the bound.
    async enforceVerifiedAnchorFreshness(){
        let last = this._lastVerifiedCheckpointBlock, bound = this.config['CHECKPOINT_FRESHNESS_BLOCKS'];
        if(!this.config['CHECKPOINT_FRESHNESS_STRICT'] || last === null) return;
        if(!(this.lastAppliedBlock - last > bound)) return;
        await this.haltOnDivergence(last, [{ field: 'checkpoint_freshness', a: 'tip ' + this.lastAppliedBlock,
            b: 'last verified anchor ' + last + ' (>' + bound + ' behind; no anchorable checkpoint served)' }],
            this.sources.slice(0, 1), 'checkpoint-freshness-stale');
    }

    // Mismatches when a served checkpoint names another chain or network than this replica.
    // One federation set signs every chain, so a genuine checkpoint for another chain passes
    // the quorum; only this binding keeps its roots from being compared by height here.
    // Network matching is exact because both the activation registry and signed canonical form
    // use the exact network string; a case-only variant is not the checkpoint that was signed.
    // An absent field is left to the quorum check, since the canonical signs both fields.
    checkpointBindingMismatches(c){
        let mism = [];
        if(c != null && c.chain != null && String(coinTicker(String(c.chain))).toUpperCase() !== String(this.coinTicker).toUpperCase())
            mism.push({ field: 'checkpoint_chain', a: c.chain, b: this.coinTicker });
        if(c != null && c.network != null && String(c.network) !== String(this.network))
            mism.push({ field: 'checkpoint_network', a: c.network, b: this.network });
        return mism.length ? mism : null;
    }

    // Log a transport fault or 404 without halting here (strict freshness still counts the
    // cycle from the last verified anchor and halts past the bound), keeping the failure visible.
    warnCheckpointFetchFailure(source, error){
        getLogger().warn('Checkpoint-quorum anchor: failed to fetch checkpoint for ' + this.chain + '/' +
            this.network + ' from ' + source + ' (' + error.message + '); anchor not refreshed this cycle');
    }

    // Warn and skip when source-controlled fields cannot identify a checkpoint era.
    checkpointBodyShapeSkipsAnchoring(cp){
        const plainObject = cp !== null && typeof cp === 'object' && !Array.isArray(cp);
        const networkOk = plainObject && typeof cp.network === 'string' && cp.network.trim() !== '';
        const snapshotOk = plainObject && Number.isSafeInteger(cp.snapshot_block) && cp.snapshot_block >= 0;
        if(plainObject && networkOk && snapshotOk) return false;
        const snapshotBlock = plainObject ? cp.snapshot_block : undefined;
        const network = plainObject ? cp.network : undefined;
        getLogger().warn('Checkpoint-quorum anchor: served body for ' + this.chain + '/' + this.network +
            ' is not a checkpoint (snapshot_block ' + JSON.stringify(snapshotBlock) + ', network ' +
            JSON.stringify(network) + '); cannot judge pre-commitment, source may be withholding ' +
            'anchorable checkpoints, not anchoring this cycle');
        return true;
    }

    // Return true when the checkpoint cannot be anchored this cycle: malformed, rootless, below the
    // commitment flag-day, or a seq regression. A valid legacy checkpoint stays silent only
    // until the first anchor verifies. No skip halts here; strict freshness measures the cycle.
    checkpointSkipsAnchoring(cp){
        if(this.checkpointBodyShapeSkipsAnchoring(cp)) return true;
        if(checkpointVerifier.commitmentMissing(cp)){
            getLogger().warn('Checkpoint-quorum anchor: source served a ROOTLESS checkpoint for ' +
                this.chain + '/' + this.network + ' at block ' + cp.block_index +
                ' (seq ' + cp.checkpoint_seq + ', snapshot_block ' + cp.snapshot_block +
                '), at/above the checkpoint-commitment flag-day where the federation never signs one; ' +
                'source may be withholding anchorable checkpoints, not anchoring this cycle');
            return true;
        }
        // Treat pre-commitment checkpoints as normal before the first anchor. After one verifies,
        // the same shape is a rewind or withholding signal even when its seq is higher.
        if(cp.state_root == null || !checkpointVerifier.commitmentActive(cp)){
            if(this._lastVerifiedCheckpointSeq !== null || this._lastVerifiedCheckpointBlock !== null){
                getLogger().warn('Checkpoint-quorum anchor: source served a PRE-COMMITMENT checkpoint for ' +
                    this.chain + '/' + this.network + ' at block ' + cp.block_index + ' (seq ' +
                    cp.checkpoint_seq + ', snapshot_block ' + cp.snapshot_block +
                    ') after a commitment-active checkpoint already verified (last verified seq ' +
                    this._lastVerifiedCheckpointSeq + '); source may have rewound or be withholding newer ' +
                    'checkpoints, not anchoring this cycle');
            }
            return true;
        }
        if(typeof cp.block_index !== 'number'){
            getLogger().warn('Checkpoint-quorum anchor: served checkpoint for ' + this.chain + '/' +
                this.network + ' has a non-number block_index (' + JSON.stringify(cp.block_index) +
                ', seq ' + cp.checkpoint_seq + '); source may be withholding anchorable checkpoints, ' +
                'not anchoring this cycle');
            return true;
        }
        if(checkpointVerifier.tryCanonicalCheckpoint(cp) === null){
            getLogger().warn('Checkpoint-quorum anchor: served checkpoint for ' + this.chain + '/' +
                this.network + ' at block ' + cp.block_index + ' (seq ' + cp.checkpoint_seq +
                ') has a malformed signed form; source may be withholding anchorable checkpoints, ' +
                'not anchoring this cycle');
            return true;
        }
        // A genuine federation sequence only advances, so a lower seq means the source rewound.
        // Compare the signed form, so a string or array served for the seq cannot slip past.
        // An unreadable seq goes on to the quorum check, which no genuine signature passes for it.
        let seq = signedCheckpointSeq(cp.checkpoint_seq);
        if(this._lastVerifiedCheckpointSeq !== null && seq !== null && seq < this._lastVerifiedCheckpointSeq){
            getLogger().warn('Checkpoint-quorum anchor: seq regression for ' + this.chain + '/' + this.network +
                ' (served seq ' + cp.checkpoint_seq + ' < last verified ' + this._lastVerifiedCheckpointSeq +
                '); source may be withholding newer checkpoints, not anchoring');
            return true;
        }
        return false;
    }

    // Freshness is advisory by default. Strict mode returns a mismatch after one checkpoint
    // verifies so the caller can halt on the stale anchor.
    checkpointFreshnessMismatches(cp){
        if(!(this.lastAppliedBlock - cp.block_index > this.config['CHECKPOINT_FRESHNESS_BLOCKS'])) return null;
        getLogger().warn('Checkpoint-quorum anchor: stale anchor for ' + this.chain + '/' + this.network +
            ' (latest checkpoint at ' + cp.block_index + ', replica tip ' + this.lastAppliedBlock +
            ', >' + this.config['CHECKPOINT_FRESHNESS_BLOCKS'] + ' blocks behind); tail past it is unanchored');
        if(this.config['CHECKPOINT_FRESHNESS_STRICT'] && this._lastVerifiedCheckpointBlock !== null){
            return [{ field: 'checkpoint_freshness', a: 'tip ' + this.lastAppliedBlock,
                b: 'newest anchor ' + cp.block_index + ' (>' + this.config['CHECKPOINT_FRESHNESS_BLOCKS'] + ' behind)' }];
        }
        return null;
    }

    // Record a successful rotation follow, return divergence mismatches, or log a wait.
    // The seq recorded is the ATTESTED range step's, never the served body's: the served
    // checkpoint failed the pinned quorum, so none of its own fields are authenticated.
    async processRotationFollow(cp, source, result){
        if(result.verdict === 'ok'){
            await this.recordVerifiedCheckpointSeq(result.attested.checkpoint_seq);
            await this.recordVerifiedCheckpointBlock(result.attested.block_index);
            getLogger().info('Checkpoint-quorum anchor OK (rotation-followed): ' + this.chain + '/' +
                this.network + ' block ' + result.attested.block_index + ' (seq ' + result.attested.checkpoint_seq + ')');
            return null;
        }
        if(result.verdict === 'divergence') return result.mismatches;
        getLogger().warn('Checkpoint-quorum anchor: cannot follow validator rotation to ' + this.chain + '/' +
            this.network + ' block ' + cp.block_index + ' (seq ' + cp.checkpoint_seq + ') via ' + source +
            ': ' + (result.reason || 'inconclusive') + '; anchor not refreshed this cycle');
        return null;
    }

    // Advance the high-water mark of verified checkpoint sequences. Monotonic: a later
    // verify never lowers it, so a subsequent regressed seq is rejected by the anchor.
    async recordVerifiedCheckpointSeq(seq){
        // Store the signed integer form, whatever JSON type the source served it as.
        let signedSeq = signedCheckpointSeq(seq);
        if(signedSeq === null) return;
        if(this._lastVerifiedCheckpointSeq !== null && signedSeq < this._lastVerifiedCheckpointSeq) return;
        if(this._lastVerifiedCheckpointSeq === null || signedSeq > this._lastVerifiedCheckpointSeq)
            this._lastVerifiedCheckpointSeq = signedSeq;
        if(this.db && typeof this.db.setSyncState === 'function')
            await this.db.setSyncState(this.verifiedCheckpointSeqKey(), String(this._lastVerifiedCheckpointSeq));
    }

    verifiedCheckpointSeqKey(){ return 'verified_checkpoint_seq:' + this.dbType; }
    verifiedCheckpointBlockKey(){ return 'verified_checkpoint_block:' + this.dbType; }

    async loadVerifiedCheckpointSeq(){
        if(this._lastVerifiedCheckpointSeq !== null) return;
        if(!this.db || typeof this.db.getSyncState !== 'function') return;
        let value = await this.db.getSyncState(this.verifiedCheckpointSeqKey(), { rethrow: true });
        if(value === null || value === undefined) return;
        let seq = signedCheckpointSeq(value);
        if(seq === null) return;
        this._lastVerifiedCheckpointSeq = seq;
        getLogger().info('Reloaded verified checkpoint seq ' + seq + ' for ' +
            this.chain + '/' + this.network + '/' + this.dbType + ' (survives restart)');
    }

    // Restore the durable strict-freshness base before startup catch-up can run an
    // anchor cycle. Invalid values remain unset rather than weakening the monotonic
    // high-water mark with a value that cannot be a block height.
    async loadVerifiedCheckpointBlock(){
        if(this._lastVerifiedCheckpointBlock !== null) return;
        if(!this.db || typeof this.db.getSyncState !== 'function') return;
        let value = await this.db.getSyncState(this.verifiedCheckpointBlockKey(), { rethrow: true });
        if(value === null || value === undefined) return;
        let blockIndex = Number(value);
        if(!Number.isSafeInteger(blockIndex) || blockIndex < 0) return;
        this._lastVerifiedCheckpointBlock = blockIndex;
        getLogger().info('Reloaded verified checkpoint block ' + blockIndex + ' for ' +
            this.chain + '/' + this.network + '/' + this.dbType + ' (survives restart)');
    }

    // Advance and durably persist the verified checkpoint height that strict freshness
    // measures from. Both the memory value and sync_state marker are monotonic.
    async recordVerifiedCheckpointBlock(blockIndex){
        if(!Number.isSafeInteger(blockIndex) || blockIndex < 0) return;
        if(this._lastVerifiedCheckpointBlock !== null && blockIndex <= this._lastVerifiedCheckpointBlock) return;
        if(this.db && typeof this.db.setSyncState === 'function'){
            let persisted = await this.db.setSyncState(this.verifiedCheckpointBlockKey(), String(blockIndex));
            if(persisted === false) return;
        }
        this._lastVerifiedCheckpointBlock = blockIndex;
        await this.clearCatchUpAnchorMark();
    }

    // Compare a checkpoint's committed roots to the replica's OWN recomputed
    // state_tree_roots row. Returns { status: 'match'|'mismatch'|'missing', mismatches }.
    async checkpointRootsMatchLocal(c){
        let rows = await this.db.getStateTreeRootByBlock(c.block_index, this.coinTicker, this.network);
        if(!rows || !rows.length) return { status: 'missing', mismatches: [] };
        let local = rows[0], mism = [];
        if(String(local.state_root).toLowerCase() !== String(c.state_root).toLowerCase())
            mism.push({ field: 'state_root', a: c.state_root, b: local.state_root });
        // A signed block_merkle_root with no local value to check it against waits, never
        // matches (the column is NOT NULL, so this only fires if that invariant breaks).
        if(!mism.length && c.block_merkle_root != null && local.block_merkle_root == null)
            return { status: 'missing', mismatches: [] };
        if(c.block_merkle_root != null && local.block_merkle_root != null
                && String(local.block_merkle_root).toLowerCase() !== String(c.block_merkle_root).toLowerCase())
            mism.push({ field: 'block_merkle_root', a: c.block_merkle_root, b: local.block_merkle_root });
        return { status: mism.length ? 'mismatch' : 'match', mismatches: mism };
    }

    // The oracle_publish validator set [{pubkey, weight, source}] at a BTC snapshot
    // height, computed from the replica's OWN staking tables. Uses the AS-OF variant
    // (getStakeWeightsByCapabilityAsOf), not the live getStakeWeightsByCapability:
    // a SLASH zeroes stakes.amount in place, so the live query run at the current tip
    // would understate the weight that stakes_root[snapshotBlock] committed in order
    // and could false-drop a source -> false-halt on a legitimate rotation. The as-of
    // variant adds back post-snapshot slash debits, reproducing the committed set so
    // it cannot drift from what stateCommitment.gatherStakeEntries committed at S.
    // checkpoint.verifyCheckpoint source-dedupes it for the quorum.
    async oraclePublishSetAt(snapshotBlock){
        const caps = btcStakeCapabilities();
        const cap  = 'oracle_publish';
        // Pass the ticker: the source-cap and collation gates are keyed '<TICKER>:<network>'.
        const rows = await this.db.getStakeWeightsByCapabilityAsOf(cap, snapshotBlock, caps[cap], VALIDATOR_QUERY_LIMIT, this.coinTicker, this.network);
        const set  = [], ZERO = M.canonicalAmount('0');
        for(const r of (rows || [])){
            if(!r || r.pubkey == null) continue;
            if(M.canonicalAmount(String(r.weight == null ? '0' : r.weight)) === ZERO) continue;   // zero cannot qualify
            set.push({ pubkey: String(r.pubkey), weight: String(r.weight), source: String(r.source) });
        }
        // Carry the cap overflow so meetsStakeThreshold's truncated-snapshot guard still sees it
        if(rows && rows.truncated === true) set.truncated = true;
        return set;
    }

    // Signer sets live only in BTC's stakes (spec §4.1), so other chains cannot follow rotation.
    canFollowRotation(){ return this.coinTicker === 'BTC'; }

    // Roll the pinned trust root FORWARD to `cp` across validator rotation (spec §7.3),
    // seeded by the out-of-band pinned checkpoint. BTC-only: the signer set for every
    // chain is the oracle_publish set in BTC's stakes_root (§4.1). Returns:
    //   { verdict: 'ok', attested }       the walk reached cp's height through steps whose
    //                                     quorum verified against the forward-followed
    //                                     authoritative set and whose roots equal the
    //                                     replica's recompute, and cp equals that last
    //                                     step (`attested`) on every signed field.
    //   { verdict: 'wait', reason }       inconclusive (transport / incomplete range /
    //                                     a step whose signer set is not yet attested /
    //                                     a height not yet recomputed here / a served cp
    //                                     that differs from the attested step). No halt.
    //   { verdict: 'divergence', mismatches }
    //                                     a checkpoint failed quorum under an
    //                                     AUTHORITATIVE set, or its roots disagree with
    //                                     the recompute. Caller halts.
    // Each step's signer set is computed from the replica's own staking tables at the
    // step's snapshot_block, trusted only once that height is attested (covered by an
    // already-adopted checkpoint whose committed state_root == the recompute). Trust
    // flows forward from the pinned seed; the set that signs N+1 is the one committed
    // in the previous trusted checkpoint's (attested) state, never N+1's own.
    // Fetch the range from the same out-of-band anchor as /latest (`source`), so the
    // audited source cannot withhold the rotation chain either.
    async followCheckpointForward(cp, seed, source){
        let rangeSource = source || this.config['CHECKPOINT_ANCHOR_URL'] || this.primarySource();
        if(!this.canFollowRotation()) return { verdict: 'wait', reason: 'rotation following is BTC-only' };
        if(!seed || seed.state_root == null || typeof seed.block_index !== 'number')
            return { verdict: 'wait', reason: 'pinned seed checkpoint is malformed' };
        if(cp.block_index <= seed.block_index) return { verdict: 'wait', reason: 'checkpoint is not past the pinned seed' };

        // Bootstrap: the seed is the out-of-band trust root; the replica's own recompute
        // at seed.block_index must match it, else the replica is on a different chain.
        let seedCmp = await this.checkpointRootsMatchLocal(seed);
        if(seedCmp.status === 'missing')
            return { verdict: 'wait', reason: 'seed height ' + seed.block_index + ' not recomputed locally yet' };
        if(seedCmp.status === 'mismatch') return { verdict: 'divergence', mismatches: seedCmp.mismatches };

        let trusted = seed, from = seed.block_index + 1, guard = 0;
        while(trusted.block_index < cp.block_index){
            if(++guard > 10000) return { verdict: 'wait', reason: 'runaway guard tripped' };
            let fetched = await this.fetchCheckpointRange(rangeSource, from, cp.block_index);
            if(fetched.verdict) return fetched;

            let advanced = false;
            for(let next of supersedeFollow.bindingSteps(fetched.chain)){
                if(typeof next.block_index !== 'number' || next.block_index <= trusted.block_index) continue;
                let stop = await this.attestRotationStep(next, trusted);
                if(stop) return stop;
                trusted = next; from = next.block_index + 1; advanced = true;
                if(trusted.block_index >= cp.block_index) break;
            }
            // Stop when the range held nothing usable past the trusted frontier
            if(!advanced) return { verdict: 'wait', reason: 'range had nothing usable past block ' + trusted.block_index };
        }

        if(trusted.block_index !== cp.block_index)
            return { verdict: 'wait', reason: 'walk ended at block ' + trusted.block_index + ', short of the checkpoint' };
        // The served cp is unauthenticated here, so it must equal the attested step on every
        // signed field (the canonical) and on state_root, which pre-commitment canonicals omit.
        // A mismatch waits rather than halts: a row superseded between the two fetches looks the same.
        const trustedCanonical = this.canonicalServedCheckpoint(trusted);
        const servedCanonical = this.canonicalServedCheckpoint(cp);
        if(String(trusted.state_root).toLowerCase() !== String(cp.state_root).toLowerCase()
                || trustedCanonical === null || servedCanonical === null
                || trustedCanonical !== servedCanonical)
            return { verdict: 'wait', reason: 'served checkpoint (seq ' + cp.checkpoint_seq +
                ') differs from the attested range step at block ' + trusted.block_index +
                ' (seq ' + trusted.checkpoint_seq + ') on a signed field' };
        return { verdict: 'ok', attested: trusted };
    }

    // Fetch the signed-checkpoint chain over [from, to] from the anchor source.
    // Returns { chain } with at least one row, or a 'wait' verdict (never a divergence).
    async fetchCheckpointRange(rangeSource, from, to){
        let chain;
        try {
            let url = rangeSource + '/checkpoint/indexer/' + this.chain + '/' + this.network +
                      '/range?from=' + from + '&to=' + to;
            let resp = await axios.get(url, { headers: this.upstreamHeaders(), timeout: 10000 });
            chain = resp && resp.data && resp.data.checkpoints;
        } catch(e){                                              // transport: not a divergence
            return { verdict: 'wait', reason: 'range fetch failed (' + e.message + ')' };
        }
        // An empty range cannot reach the checkpoint (the source may be withholding it)
        if(!Array.isArray(chain) || !chain.length)
            return { verdict: 'wait', reason: 'empty checkpoint range from ' + from };
        return { chain };
    }

    // Verify one rotation step `next` against the current trust root `trusted`.
    // Returns null when `next` is attested and extends the frontier, else the verdict to stop on.
    async attestRotationStep(next, trusted){
        let binding = this.checkpointBindingMismatches(next);
        if(binding) return { verdict: 'divergence', mismatches: binding, haltReason: 'checkpoint-binding-mismatch' };
        // Stop at a checkpoint past the replica tip, since it is not recomputed here yet
        if(next.block_index > this.lastAppliedBlock)
            return { verdict: 'wait', reason: 'range checkpoint ' + next.block_index + ' is past the replica tip' };
        // Classify an active but structurally rootless checkpoint before signer verification.
        if(checkpointVerifier.commitmentMissing(next))
            return { verdict: 'wait', reason: 'range checkpoint ' + next.block_index + ' (seq ' +
                next.checkpoint_seq + ', snapshot_block ' + next.snapshot_block +
                ') is ROOTLESS at or above the checkpoint-commitment flag day; source may be withholding anchorable checkpoints' };
        // Stop at a pre-commitment checkpoint whose roots are outside the signed bytes.
        if(next.state_root == null || !checkpointVerifier.commitmentActive(next))
            return { verdict: 'wait', reason: 'pre-commitment checkpoint ' + next.block_index +
                ' in range (roots not signed)' };
        if(checkpointVerifier.tryCanonicalCheckpoint(next) === null)
            return { verdict: 'wait', reason: 'range checkpoint ' + next.block_index +
                ' has a malformed signed form' };
        // The wire carries the raw height; the signer buried it once when it resolved its set.
        if(!Number.isSafeInteger(next.snapshot_block) || next.snapshot_block < 0)
            return { verdict: 'wait', reason: 'signer set at snapshot ' + next.snapshot_block + ' not yet attested' };
        const lookupBlock = buriedSnapshotBlock(next.snapshot_block, this.network);
        // The trust root vouches for replica state through its frontier, so gate
        // the buried signer-set height rather than the later declared height.
        if(lookupBlock > trusted.block_index)
            return { verdict: 'wait', reason: 'signer set at declared snapshot ' + next.snapshot_block +
                ' (buried height ' + lookupBlock + ') not yet attested' };
        let vset = await this.oraclePublishSetAt(lookupBlock);
        // A set past the stake-weight cap under-counts S: never attest on it, but a cap
        // overflow is not proof of divergence, so wait rather than halt.
        if(vset.truncated === true)
            return { verdict: 'wait', reason: 'oracle_publish signer set at snapshot ' + next.snapshot_block +
                ' is truncated (federation exceeds the stake-weight cap); step not attested' };
        const verification = this.verifyServedCheckpoint(next, vset);
        if(!verification)
            return { verdict: 'wait', reason: 'malformed checkpoint ' + next.block_index + ' in range' };
        if(!verification.valid)
            return { verdict: 'divergence', mismatches: [{ field: 'checkpoint_quorum',
                a: 'quorum-signed (federation)',
                b: 'INVALID at block ' + next.block_index + ' under the authoritative oracle_publish set at snapshot ' + next.snapshot_block }] };
        // Attest `next` so its rows extend the trusted frontier for the next step.
        let cmp = await this.checkpointRootsMatchLocal(next);
        if(cmp.status === 'missing')
            return { verdict: 'wait', reason: 'step height ' + next.block_index + ' not recomputed locally yet' };
        if(cmp.status === 'mismatch') return { verdict: 'divergence', mismatches: cmp.mismatches };
        return null;
    }

    effectiveReorgTip(storedTip){
        const cursor = Number(this.lastAppliedBlock);
        const stored = Number(storedTip);
        const hasCursor = this.lastAppliedBlock !== null && Number.isFinite(cursor);
        const hasStored = storedTip !== null && Number.isFinite(stored);
        if(!hasCursor) return hasStored ? stored : null;
        return hasStored ? Math.max(cursor, stored) : cursor;
    }

    // The tip a reorg is judged against: the larger of the cursor and the stored tip,
    // because a committed block whose verification threw leaves the cursor below the
    // rows. A failed stored-tip read halts instead of letting the cursor alone decide,
    // since a reorg dropped as above-tip would leave the orphaned rows in place.
    // Returns { failed: true } after halting, else { tip }.
    async readReorgTip(event){
        try {
            const storedTip = await this.db.getLastBlock(null, { rethrow: true });
            return { failed: false, tip: this.effectiveReorgTip(storedTip) };
        } catch(e){
            await this.haltForReorgRollbackFailure(event, e);
            return { failed: true, tip: null };
        }
    }

    ignoreReorgWithoutTip(event, tip){
        if(tip === null){
            getLogger().warn('Ignoring reorg for ' + this.chain + '/' + this.network +
                ': no committed tip yet (replica empty); a reorg has nothing to roll back');
            return true;
        }
        return false;
    }

    ignoreReorgAboveTip(event, tip){
        if(tip !== null && event.block_index > tip){
            getLogger().warn('Ignoring reorg for ' + this.chain + '/' + this.network +
                ': target block ' + event.block_index + ' is above the replica tip (' +
                tip + '); a reorg to an unapplied block is a no-op');
            return true;
        }
        return false;
    }

    async haltForExcessiveRollback(event, depth){
        await this.haltOnDivergence(event.block_index,
            [{ field: 'rollback_depth', depth, max: this.maxRollbackDepth }],
            this.sources.slice(0, 1), 'max-rollback-depth-exceeded');
    }

    refuseExcessiveRollback(event, committedTip, retroactiveReports){
        if(!this.rollbackGuard) return false;
        const depth = this.rollbackGuard.depthFor(committedTip, event.block_index);
        if(depth <= this.maxRollbackDepth) return false;
        const admission = this.retroactiveReorgAdmission(event, depth, retroactiveReports);
        if(admission.admit) return false;
        if(admission.reason === 'no_quorum' && retroactiveReports) return true;
        getLogger().error('Refusing deep rewind at block ' + event.block_index +
            ': reason=' + admission.reason + ', depth=' + depth +
            ' blocks, retroactive cap=' + admission.capBlocks + ' blocks');
        return Promise.resolve(this.haltForExcessiveRollback(event, depth)).then(() => true);
    }

    async refuseRewindBelowBootstrapFloor(event, committedTip){
        if(!ClientSync.prototype.isTruncated.call(this) || event.block_index > this._bootstrapBase) return false;
        const depth = this.rollbackGuard
            ? this.rollbackGuard.depthFor(committedTip, event.block_index) : null;
        getLogger().error('Refusing rewind at block ' + event.block_index + ': truncation floor=' +
            this._bootstrapBase + ', depth=' + depth);
        await this.haltOnDivergence(event.block_index,
            [{ field: 'rollback_target', target: event.block_index, base: this._bootstrapBase }],
            this.sources.slice(0, 1), 'rewind-below-bootstrap-floor');
        return true;
    }

    async applyReorgRollbackUnderLock(event, expectedTip, retroactiveReports){
        if(this._halted){
            if(typeof this.refuseReorgWhileHalted === 'function') this.refuseReorgWhileHalted(event);
            return false;
        }
        if(typeof expectedTip === 'number' && this.lastAppliedBlock !== expectedTip){
            getLogger().warn('Skipping reorg for ' + this.chain + '/' + this.network +
                ': expected replica tip ' + expectedTip + ' moved to ' + this.lastAppliedBlock +
                ' before the apply lock was taken');
            return false;
        }
        const storedTip = this.db && typeof this.db.getLastBlock === 'function'
            ? await this.db.getLastBlock(null, { rethrow: true }) : null;
        const committedTip = ClientSync.prototype.effectiveReorgTip.call(this, storedTip);
        // Re-test the target after taking the lock because an earlier rollback may lower the tip.
        if(committedTip !== null && event.block_index > committedTip){
            getLogger().warn('Skipping reorg for ' + this.chain + '/' + this.network +
                ': target block ' + event.block_index + ' is above the replica tip (' +
                committedTip + ') once the apply lock was taken; a no-op');
            return false;
        }
        const refusal = ClientSync.prototype.refuseExcessiveRollback.call(
            this, event, committedTip, retroactiveReports);
        if(refusal === true || (refusal && await refusal)) return false;
        if(await ClientSync.prototype.refuseRewindBelowBootstrapFloor.call(this, event, committedTip))
            return false;
        // Lower the verified marker before deleting rows so a failed write leaves them held.
        try {
            await this.beginRowRemoval(event.block_index - 1);
            try {
                if(this.rollbackGuard){
                    this.rollbackGuard.record(committedTip, event.block_index);
                    await this.persistRollbackGuardState();
                }
                await this.rollback.rollback(event.block_index);
            } finally {
                this.endRowRemoval();
            }
            this.lastAppliedBlock = event.block_index - 1;
            this._reorgGeneration++;
            // Reload the new tip's hashes, genesis block 0 included.
            if(this.lastAppliedBlock >= 0)
                this.lastHashes = await this.db.getBlockHashRow(this.lastAppliedBlock);
            else
                this.lastHashes = null;
        } catch(e){
            await this.haltForReorgRollbackFailure(event, e);
            throw e;
        }
        return true;
    }

    async applyReorgRollback(event, expectedTip, retroactiveReports){
        let applied = await this.withApplyLock(() =>
            ClientSync.prototype.applyReorgRollbackUnderLock.call(
                this, event, expectedTip, retroactiveReports));
        if(!applied) return false;
        // The source rewrote dispensers off-stream for the orphaned blocks, so arm a reconcile
        // for the next status tick or catch-up rather than waiting out the interval.
        if(this.dbType === 'decoder') this._dispenserReconcileAfterReorg = true;
        return true;
    }

    async haltForReorgRollbackFailure(event, error){
        getLogger().error(util.format('Reorg rollback failed for %s/%s (%s) rewinding to block %s:',
            this.chain, this.network, this.dbType, event.block_index, error));
        await this.haltOnDivergence(event.block_index,
            [{ field: 'reorg_rollback_failed', error: String(error && error.message ? error.message : error) }],
            this.sources.slice(0, 1), 'reorg-rollback-failed');
    }

    refuseReorgWhileHalted(event){
        if(!this._halted) return false;
        getLogger().error('Refusing reorg at block ' + event.block_index + ' for ' + this.chain + '/' +
            this.network + '/' + this.dbType + ': client is HALTED (' + this._halted.reason +
            ') at block ' + this._halted.blockIndex +
            '; committed rows are left in place for operator inspection');
        return true;
    }

    async handleReorg(event, retroactiveReports, expectedTip){
        getLogger().info('Reorg event received for ' + this.chain + '/' + this.network + ' at block ' + event.block_index);
        if(this.refuseReorgWhileHalted(event)) return;

        const tipRead = await this.readReorgTip(event);
        if(tipRead.failed) return;
        const committedTip = tipRead.tip;
        if(this.ignoreReorgWithoutTip(event, committedTip)) return;
        if(this.ignoreReorgAboveTip(event, committedTip)) return;

        const refusal = this.refuseExcessiveRollback(event, committedTip, retroactiveReports);
        if(refusal === true || (refusal && await refusal)) return;

        try {
            if(!await this.applyReorgRollback(event, expectedTip, retroactiveReports)) return;
        } catch(e){
            // applyReorgRollback already halted under the apply lock.
            if(!this._halted || this._halted.reason !== 'reorg-rollback-failed')
                await this.haltForReorgRollbackFailure(event, e);
        }
        this.prunePendingReorgs();
        this.pruneBlockWorkAboveTip();
    }

    // Require matching quorum evidence for deep retroactive reports rather than
    // letting the confirmation timeout unwind from one source. `rewind` marks a
    // re-delivered forked head, which re-fetches the tip after the unwind.
    async handleSourceReorg(event, sourceIndex, rewind){
        if(this.refuseReorgWhileHalted(event)) return;
        if(this._evictedSources.has(sourceIndex)){
            getLogger().warn('Ignoring reorg at block ' + event.block_index + ' from evicted source ' +
                (this.sources[sourceIndex] || ('#' + sourceIndex)) + ' for ' + this.chain + '/' + this.network);
            return;
        }
        if(sourceIndex === undefined || sourceIndex === null)
            return this.applyAgreedReorg({ event, rewind: !!rewind });
        const tipRead = await this.readReorgTip(event);
        if(tipRead.failed) return;
        const committedTip = tipRead.tip;
        if(this.ignoreReorgWithoutTip(event, committedTip) ||
           this.ignoreReorgAboveTip(event, committedTip)) return;

        const depth = this.rollbackGuard.depthFor(committedTip, event.block_index);
        const retroactiveQuorumRequired = depth > this.maxRollbackDepth && !!event.retroactive &&
            this.activeSourceCount() > 1;
        if(!this.sourceReorgQuorumActive() && !retroactiveQuorumRequired){
            const entry = { event, rewind: !!rewind, reports: new Map() };
            this.recordReorgReport(entry, event, sourceIndex);
            return this.applyAgreedReorg(entry);
        }

        const entry = this.recordReorgVote(event, sourceIndex, rewind);
        if(depth > this.maxRollbackDepth) entry.deep = true;
        if(this.activeReorgVotes(entry) >= this.effectiveQuorum()){
            if(depth > this.maxRollbackDepth){
                const admission = this.retroactiveReorgAdmission(event, depth,
                    this.activeRetroactiveReports(entry));
                if(admission.reason === 'no_quorum'){
                    if(entry.timer) clearTimeout(entry.timer);
                    entry.timer = null;
                    return;
                }
                entry.event = event;
            }
            this.clearPendingReorg(event.block_index);
            getLogger().info('Reorg at block ' + event.block_index + ' confirmed by ' +
                this.activeReorgVotes(entry) + ' source(s); unwinding');
            return this.applyAgreedReorg(entry);
        }
        if(depth <= this.maxRollbackDepth || !this.entryHasRetroactiveReport(entry))
            this.armReorgQuorumTimer(event.block_index);
    }

    recordReorgVote(event, sourceIndex, rewind){
        const height = event.block_index;
        let entry = this._pendingReorgs.get(height);
        if(!entry && this._recentDeepReorgs.has(height)){
            entry = this._recentDeepReorgs.get(height);
            this._recentDeepReorgs.delete(height);
            this._pendingReorgs.set(height, entry);
        }
        if(!entry){
            entry = { votes: new Set(), timer: null, event, rewind: false, reports: new Map() };
            this._pendingReorgs.set(height, entry);
        }
        entry.votes.add(sourceIndex);
        this.recordReorgReport(entry, event, sourceIndex);
        if(rewind) entry.rewind = true;
        return entry;
    }

    recordReorgReport(entry, event, sourceIndex){
        if(!entry.reports) entry.reports = new Map();
        const retroactive = event && event.retroactive;
        entry.reports.set(sourceIndex, {
            source: sourceIndex,
            target: retroactive && retroactive.target,
            rules_to: retroactive && retroactive.rules_to
        });
    }

    activeRetroactiveReports(entry){
        if(!entry || !entry.reports) return [];
        return [...entry.reports.values()].filter(report => !this._evictedSources.has(report.source));
    }

    entryHasRetroactiveReport(entry){
        return this.activeRetroactiveReports(entry).some(report =>
            report.target !== undefined || report.rules_to !== undefined);
    }

    retroactiveReorgAdmission(event, depth, reports){
        const retroactive = event && event.retroactive &&
            event.retroactive.target === event.block_index ? event.retroactive : null;
        // The indexer source uses RETROACTIVE_REPLAY_CAP_BLOCKS. This replica setting is
        // deliberately separate; both defaults describe the same 72-hour chain window.
        const capBlocks = retroactiveCapBlocks(this.coinTicker,
            this.config['RETROACTIVE_REWIND_CAP_HOURS'] || 72);
        return Object.assign({ capBlocks }, admitRetroactiveRewind({
            depth,
            capBlocks,
            retroactive,
            reports: reports || [],
            quorum: this.effectiveQuorum()
        }));
    }

    // Count only votes from sources still active, as the block tally does.
    activeReorgVotes(entry){
        return [...entry.votes].filter(idx => !this._evictedSources.has(idx)).length;
    }

    clearPendingReorg(height){
        let entry = this._pendingReorgs.get(height);
        if(entry && entry.timer) clearTimeout(entry.timer);
        this._pendingReorgs.delete(height);
        this._strictReorgPending.delete(height);
    }

    rememberDeepReorgEvidence(height, entry){
        this._recentDeepReorgs.delete(height);
        this._recentDeepReorgs.set(height, entry);
        while(this._recentDeepReorgs.size > RECENT_DEEP_REORG_MEMORY){
            const oldest = this._recentDeepReorgs.keys().next().value;
            this._recentDeepReorgs.delete(oldest);
        }
    }

    // Drop every held report and its timer when a halt stops the live apply path.
    clearAllPendingReorgs(){
        for(let [height] of this._pendingReorgs) this.clearPendingReorg(height);
        this._recentDeepReorgs.clear();
        this._strictReorgPending.clear();
    }

    // Drop held reports an unwind made moot: a height above the new tip is a no-op.
    prunePendingReorgs(){
        if(this.lastAppliedBlock === null) return;
        for(let height of [...this._pendingReorgs.keys()]){
            if(height > this.lastAppliedBlock) this.clearPendingReorg(height);
        }
    }

    async applyAgreedReorg(entry){
        if(entry.rewind) await this.rewindForkedHead(entry.event.block_index,
            this.activeRetroactiveReports(entry), entry.event.retroactive);
        else await this.handleReorg(entry.event, this.activeRetroactiveReports(entry));
    }

    // A reorg report at a committed height is not uncontested when the block quorum that
    // applied that height still stands behind it: a quorum of active sources, none of
    // which joined the report, already vouched for the stored row. The report is then a
    // dissent from the applied majority, so its sources are struck (and evicted at the
    // threshold) exactly as the block tally strikes them, and nothing is unwound. The
    // check runs at the timeout, not on arrival, so a genuine reorg keeps the whole
    // window to gather a quorum of its own. A height no live quorum applied (bootstrap,
    // catch-up, a lone-report timeout, or one past APPLIED_QUORUM_MEMORY) keeps the
    // designed liveness fallback, as does any height whose stored row cannot be read.
    async refuteLateDissent(height, entry){
        let record = this._appliedQuorums.get(height);
        if(!record || this.lastAppliedBlock === null || height > this.lastAppliedBlock) return false;
        let standing = record.members.filter(idx => !this._evictedSources.has(idx) && !entry.votes.has(idx));
        if(standing.length < this.effectiveQuorum()) return false;
        let stored = this.lastHashes;
        if(height !== this.lastAppliedBlock){
            try { stored = await this.db.getBlockHashRow(height, null, { rethrow: true }); }
            catch(e){ return false; }
        }
        if(!stored || this.indexerBlockRowMismatch(record.row, stored)) return false;
        // The read above yields, so the entry may have been resolved meanwhile.
        if(this._pendingReorgs.get(height) !== entry) return true;
        let dissenters = [...entry.votes].filter(idx => !this._evictedSources.has(idx));
        this.clearPendingReorg(height);
        getLogger().warn('Cross-source quorum timeout for reorg at block ' + height + ': the report from ' +
            dissenters.map(idx => this.sources[idx] || ('#' + idx)).join(', ') + ' contradicts the ' +
            standing.length + ' source(s) whose quorum applied it; not unwinding, striking the dissent');
        for(let idx of dissenters) this.strikeSource(idx, height);
        return true;
    }

    armReorgQuorumTimer(height){
        if(this._stopping) return;
        let entry = this._pendingReorgs.get(height);
        if(!entry || entry.timer) return;

        // Arm one liveness fallback, as armBlockQuorumTimer does: strict confirmation
        // refuses a lone report and keeps it for a later vote; otherwise apply it.
        entry.timer = setTimeout(async () => {
            if(this._stopping) return;
            entry.timer = null;
            if(this._pendingReorgs.get(height) !== entry) return;
            // Before the strict branch: a refuted report must not hold catch-up either.
            if(await this.refuteLateDissent(height, entry)) return;
            if(this._stopping || this._pendingReorgs.get(height) !== entry) return;
            if(entry.deep && this.activeReorgVotes(entry) < this.effectiveQuorum()){
                if(this.entryHasRetroactiveReport(entry)) return;
                const voters = [...entry.votes].filter(idx => !this._evictedSources.has(idx));
                this.rememberDeepReorgEvidence(height, entry);
                this.clearPendingReorg(height);
                const strikeHeight = Number.isSafeInteger(this.lastAppliedBlock)
                    ? this.lastAppliedBlock : height;
                getLogger().warn('Cross-source quorum timeout for over-depth reorg at block ' + height +
                    ': no quorum, not unwinding or halting; striking ' + voters.length + ' source(s)');
                for(const idx of voters) this.strikeSource(idx, strikeHeight);
                return;
            }
            if(this.config['HASH_CONFIRM_STRICT']){
                getLogger().error('STRICT: Cross-source quorum timeout for reorg at block ' + height +
                    ', refusing to unwind on ' + this.activeReorgVotes(entry) + ' source(s) (HASH_CONFIRM_STRICT=true)');
                this._strictReorgPending.add(height);
                return;
            }
            this._pendingReorgs.delete(height);
            // Never unwind on a report whose source was evicted while it waited.
            if(!this.activeReorgVotes(entry)){
                getLogger().error('Cross-source quorum timeout for reorg at block ' + height +
                    ': the held report is no longer an active source\'s; not unwinding');
                return;
            }
            getLogger().info('Cross-source quorum timeout for reorg at block ' + height +
                ', applying the uncontested report');
            try {
                await this.trackInFlight(this.applyAgreedReorg(entry));
            } catch(e){
                if(e instanceof BootstrapExhaustedError) return this.handleWsChainError(e);
                getLogger().error(util.format('Error unwinding reorg at block ' + height + ' after cross-source timeout:', e));
            }
        }, this.config['HASH_CONFIRM_TIMEOUT']);
    }
}

// Exposed for the WS-chain escalation tests and any caller that needs to
// distinguish permanent bootstrap exhaustion from transient sync errors. Hung on
// the class rather than on module.exports so the file has ONE export shape.
ClientSync.BootstrapExhaustedError = BootstrapExhaustedError;
ClientSync.decodeSnapshotBody = decodeSnapshotBody;

// The durable last-verified block and the durable halt write live in their own modules.
Object.assign(ClientSync.prototype, verifiedTip, haltPersistence, sourceRetry, catchUpAnchorGrace,
    catchUpFailover);

module.exports = ClientSync;
