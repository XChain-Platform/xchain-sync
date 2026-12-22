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
 * XChain Indexer Sync - Client Rollback
 *
 * Handles rolling back the local replica database to a given block.
 * The generic indexer table lists come from lifecycle.replicaRollbackTables()
 * (src/table_lifecycle.js) and the decoder lists from TOPOLOGY.decoder
 * (src/schema/replicated_tables.js): a new table is declared there, never
 * added to a list here. Only the bespoke in-place resets and restores are
 * hand-written, mirroring xchain-indexer/src/rollback/.
 * test/unit/rollback_coverage.test.js enforces that the sync set
 * covers every table ServerPoller replicates.
 *
 ********************************************************************/

const balanceHelpers = require('../db/balance_helpers');
const tokenRefold    = require('../db/token_refold');
const stats          = require('../stats/engine.js');
const envConfig      = require('../config');
const lifecycle      = require('../table_lifecycle');
const replicatedTables = require('../schema/replicated_tables');
const { activationDelayBlocks, gasTickSymbol, coinTicker } = require('../consensus-constants');
const { archiveHeadPredicate } = require('../consensus/state_hash');
// The source's parent-pick predicate and fold floor, so the reset selects every head a chunk can stamp.
const { archiveHeadPickPredicate, chunkedArchiveHeadPredicate,
        foldArchiveHeadFloor } = require('../consensus/archive_head_pick');
const { archiveAuthorScopeJoin, ARCHIVE_ROLLBACK_AUTHOR_SCOPE_ACTIVATION } = require('../consensus/gates/archive_rollback_author_scope_gate');
const gateRegistry = require('../consensus/gate_registry');
// The one schema-gap rule (errno 1146 missing table / 1054 missing column) the forward channels use.
const { isSchemaGapError } = require('../db/tables/schema_gap');
const { rollbackPreservingError } = require('./rollback_preserving_error');
const util = require('node:util');
const { getLogger } = require('../observability');
const logger = getLogger();
// ATTEST batch-rail versions and the completion stamp, shared with the forward carry in
// src/server/updated_rows.js (class 5b) so the reverse reset below cannot drift from what it delivers.
// Import the dependency-free leaf that defines them, avoiding the server carry's dependency graph.
const { ATTEST_BATCH_HEAD_VERSION, ATTEST_BATCH_CONTINUATION_VERSION,
        ATTEST_BATCH_COMPLETION_STAMP } = require('../server/updated_rows/table_specs.js');

// What markets.tick1_id / tick2_id hold for a side that is the chain's native coin
// rather than a token: the coin has no index_tickers row, and NULL is distinct inside
// a UNIQUE index, so the pair would lose its one-row-per-market key. Twin of
// Database.MARKET_NATIVE_TICK_ID in xchain-indexer/src/db/index.js; the replica cannot
// require indexer code, so the value is restated rather than imported.
const MARKET_NATIVE_TICK_ID = 0;
// The orphaned price_snapshots purge deletes at most this many rows per statement, the
// bound xchain-indexer src/db/rollback/sweeps.js uses, and retries a statement timeout at
// half the chunk up to this many times in a row before the rollback gives up.
const PRICE_SNAPSHOT_PURGE_CHUNK = 1000;
const PRICE_SNAPSHOT_PURGE_TIMEOUT_RETRIES = 3;

// MariaDB max_statement_time (1969) and MySQL max_execution_time (3024).
function isStatementTimeout(error){
    if(!error) return false;
    return error.errno === 1969 || error.errno === 3024 ||
        error.code === 'ER_STATEMENT_TIMEOUT' || error.code === 'ER_QUERY_TIMEOUT';
}

async function purgeOrphanedPriceSnapshots(db, blockIndex){
    let chunk = PRICE_SNAPSHOT_PURGE_CHUNK;
    let timeouts = 0;
    for(;;){
        let result;
        try {
            result = await db.doQuery(
                "DELETE FROM price_snapshots " +
                "WHERE reference_chain = 'BTC' AND reference_block >= ? LIMIT ?",
                [blockIndex, chunk]);
        } catch(error){
            if(!isStatementTimeout(error) || ++timeouts > PRICE_SNAPSHOT_PURGE_TIMEOUT_RETRIES)
                throw error;
            chunk = Math.max(1, Math.floor(chunk / 2));
            continue;
        }
        timeouts = 0;
        const rows = (result && result.affectedRows != null) ? Number(result.affectedRows) : 0;
        if(rows < chunk) return;
    }
}

function initializeDependencies(client, db, util){
    client.db   = db;
    client.util = util;
}

function initializeNetwork(client, network){
    // The replica's own network, the key for the publisher-scoped archive reset below.
    // MANDATORY since ARCHIVE_ROLLBACK_AUTHOR_SCOPE_ACTIVATION armed (2026-09-09): an
    // omitted or misspelled network resolves to no threshold and so reads as inactive,
    // which would silently run the legacy unscoped reset on a fleet whose source
    // indexer runs the scoped one. That is the divergence this gate exists to prevent,
    // so an un-wired construction site must fail loudly at construction instead.
    // The production wiring (SyncService.startClientSyncForChain) passes cfg.network.
    if(!ARCHIVE_ROLLBACK_AUTHOR_SCOPE_ACTIVATION.hasOwnProperty(network)){
        throw new Error('ClientRollback: network is required and must be one of ' +
            Object.keys(ARCHIVE_ROLLBACK_AUTHOR_SCOPE_ACTIVATION).join(', ') +
            ' (got ' + JSON.stringify(network) + '); the publisher-scoped archive reset ' +
            'is armed and an unknown network would silently fall back to the legacy unscoped rule');
    }
    client.network = network;
}

function initializeCoin(client, coin){
    // Frozen per-chain STAKING.ACTIVATION_DELAY_BLOCKS, needed to mirror the source
    // indexer's reorg deactivation_block re-NULL resets (see rollbackIndexer). A wrong
    // or zero delay would wrongly clear legitimately-earned deactivations, so a coin that
    // is supplied but unrecognized is a hard error (real misconfiguration). An omitted
    // coin is legacy/no-op: activationDelay stays null and the deactivation mirror is
    // skipped (with a warning) rather than run with a wrong value. The production wiring
    // (SyncService.startClientSyncForChain) always passes cfg.coin.
    // Store the TICKER: cfg.coin is the full name, while the source binds source_chain
    // and tests COIN === 'BTC' in ticker form, so the reorg mirror deletes need it too.
    client.coin = coinTicker(coin);
    let delay = activationDelayBlocks(coin); // null if omitted, undefined if unrecognized
    if(delay === undefined){
        throw new Error('ClientRollback: unrecognized coin "' + coin + '" - no frozen ACTIVATION_DELAY_BLOCKS (see src/consensus-constants.js)');
    }
    client.activationDelay = delay;
}

function initializeRollbackTables(client){
    // Generic rollback table lists, generated from the table-lifecycle
    // registry (src/table_lifecycle.js, the byte-identical twin of the
    // xchain-indexer copy). replicaRollbackTables() yields exactly the
    // source indexer's generic lists minus indexer-local tables that never
    // exist on a replica (e.g. pending_hub_pushes), so the two rollbacks
    // can no longer drift apart table-by-table: a table added to the
    // registry joins both sides at once. Per-table rationale lives with
    // the registry entries; the bespoke in-place resets/restores below
    // stay hand-written (and remain drift-guarded by the parity tests in
    // test/unit/rollback_coverage.test.js).
    let rollbackLists = lifecycle.replicaRollbackTables();
    client.blockTables  = rollbackLists.blockTables;
    client.indexTables  = rollbackLists.indexTables;
    client.dataTables   = rollbackLists.dataTables;
}

function initializeDecoderBlockTables(client){
    // ── Decoder-DB rollback (used by rollbackDecoder) ──
    // Decoder schema has no actions / balances / sync_meta. Tx-scoped tables
    // are deleted before the block-scoped transactions row that gave them their
    // tx_index scope. index_*/pubkeys/events are append-only and left untouched
    // (the sync stream re-introduces them with INSERT IGNORE).
    //
    // Leaving orphan index_* rows is safe ONLY because their AUTO_INCREMENT ids are
    // purely local artifacts that no longer feed any consensus value: under the
    // current BLOCK_HASH_VERSION the block hashes are computed from the RESOLVED strings
    // (address/tick/action/status), not from address_id/tick_id/etc. (see
    // xchain-indexer/src/db/actions.js getBlockHashes + xchain-sync/src/client/block_hasher.js). If a
    // lookup id is ever reintroduced into a consensus-visible projection, these orphan
    // rows would silently fork hashes after a reorg and this skip would become a bug.

    // Block-scoped tables, deleted by block_index. Derived from the decoder
    // replication topology (the same source ServerPoller streams from) so the
    // stream and rollback sides can no longer drift apart table-by-table,
    // mirroring the lifecycle-derived indexer lists above. Deletes run in
    // dependency order, transactions before blocks; no FK joins the two today, so
    // the order is a convention pinned by test/unit/client_rollback.test/
    // 06_rollback_decoder.test.js. The topology lists blocks first - hence the
    // copy-and-reverse.
    client.decoderBlockTables = [...replicatedTables.getTopology('decoder').blockScoped].reverse();
}

function initializeDecoderTxScopedTables(){
    // Tx-scoped tables, deleted by tx_index for the rolled-back blocks' transactions.
    // Also topology-derived. dispensers is absent from the topology's txScoped by
    // design: it is not per-block replicated (the decoder live-prunes it, which
    // the block stream can't model (see src/schema/replicated_tables.js)); it SEEDS from
    // the full snapshot and is then held in parity by the periodic apply-side reconcile
    // (ClientSync.reconcileDispensers -> ClientApplier.applyDispensersReplace), which
    // the dispensers (decoder) carve-out in src/schema/replicated_tables.js names as
    // the whole of its parity story.
    // Deleting its rows on a reorg would corrupt that replicated state with no
    // per-block stream to restore them before the next reconcile, so a reorg leaves
    // dispensers untouched and ClientSync arms that reconcile instead.
    this.decoderTxScopedTables = [...replicatedTables.getTopology('decoder').txScoped];
}

// From this height a rollback also deletes the escrow release an orphaned legacy maturity
// paired with its refund credit. Below it the release survives, as it did on every replica
// before the rule, and the re-maturity then writes a second release for the one bond. Read
// at the rollback's own target block, the same key and height the indexer reads, so a
// replica and its source cross the switch on the same block.
const MATURITY_ESCROW_REVERSAL_KEY = 'cooldown_maturity_escrow_reversal_activation.COOLDOWN_MATURITY_ESCROW_REVERSAL_ACTIVATION';

// Only errno 1146 is skipped: a replica with no escrows table never stored a release, so there is
// none to delete, and the refund delete before this one already resolved every other table named.
// A missing column (1054) must propagate, because the releases exist and a reset unstake would
// write a second one for the same bond.
async function deleteMaturityReleases(db, sql, params){
    try {
        await db.doQuery(sql, params);
    } catch(e){
        if(e.errno !== 1146) throw e;
        logger.warn('ClientRollback: no escrows table, so no cooldown maturity release to delete');
    }
}

async function reverseCapabilityMaturities(db, gasTick, statusIds, blockIndex, deleteReleases){
    const rows = await db.doQuery(
        "SELECT t.id AS tick_id FROM index_tickers t WHERE t.tick = ? AND EXISTS (" +
        "SELECT 1 FROM unstakes u WHERE u.status_id = ? AND u.cooldown_end_block >= ? AND u.block_index < ?)",
        [gasTick, statusIds.completed, blockIndex, blockIndex], null, { rethrow: true });
    const params = [gasTick, statusIds.completed, blockIndex, blockIndex];
    await db.doQuery(
        "DELETE c FROM credits c " +
        "JOIN unstakes u ON u.action_index = c.action_index AND u.source_id = c.address_id " +
        "JOIN index_tickers g ON g.id = c.tick_id AND g.tick = ? " +
        "WHERE u.status_id = ? AND u.cooldown_end_block >= ? AND u.block_index < ?",
        params);
    if(deleteReleases) await deleteMaturityReleases(db,
        "DELETE e FROM escrows AS e " +
        "JOIN unstakes u ON u.action_index = e.action_index AND u.source_id = e.address_id " +
        "JOIN index_tickers g ON g.id = e.tick_id AND g.tick = ? " +
        "WHERE u.status_id = ? AND u.cooldown_end_block >= ? AND u.block_index < ? AND CAST(e.amount AS DECIMAL(60,18)) < 0",
        params);
    await db.doQuery(
        "UPDATE unstakes SET status_id = ? WHERE status_id = ? AND cooldown_end_block >= ? AND block_index < ?",
        [statusIds.valid, statusIds.completed, blockIndex, blockIndex]);
    return (rows || []).map(row => row.tick_id);
}

async function reverseContractMaturities(db, statusIds, blockIndex, deleteReleases){
    const rows = await db.doQuery(
        "SELECT DISTINCT tick_id FROM contract_unstakes " +
        "WHERE status_id = ? AND cooldown_end_block >= ? AND block_index < ?",
        [statusIds.completed, blockIndex, blockIndex], null, { rethrow: true });
    const params = [statusIds.completed, blockIndex, blockIndex];
    await db.doQuery(
        "DELETE c FROM credits c " +
        "JOIN contract_unstakes cu ON cu.action_index = c.action_index AND cu.source_id = c.address_id AND cu.tick_id = c.tick_id " +
        "WHERE cu.status_id = ? AND cu.cooldown_end_block >= ? AND cu.block_index < ?",
        params);
    if(deleteReleases) await deleteMaturityReleases(db,
        "DELETE e FROM escrows AS e " +
        "JOIN contract_unstakes cu ON cu.action_index = e.action_index AND cu.source_id = e.address_id AND cu.tick_id = e.tick_id " +
        "WHERE cu.status_id = ? AND cu.cooldown_end_block >= ? AND cu.block_index < ? AND CAST(e.amount AS DECIMAL(60,18)) < 0",
        params);
    await db.doQuery(
        "UPDATE contract_unstakes SET status_id = ? WHERE status_id = ? AND cooldown_end_block >= ? AND block_index < ?",
        [statusIds.valid, statusIds.completed, blockIndex, blockIndex]);
    return (rows || []).map(row => row.tick_id);
}

// A path deletes its ledger rows and resets its status together or not at all, and a schema gap
// undoes that path alone: a replica without the contract tables still reverses its capability
// maturities. A savepoint statement that fails aborts the whole rollback, because committing
// after a failed undo would keep a half-reversed maturity.
async function runMaturityPath(db, path, reverse){
    const savepoint = 'cooldown_maturity_' + path;
    let tickIds = [];
    await db.doQuery('SAVEPOINT ' + savepoint);
    try {
        tickIds = await reverse();
    } catch(e){
        if(!isSchemaGapError(e)) throw e;
        await db.doQuery('ROLLBACK TO SAVEPOINT ' + savepoint);
        logger.warn('ClientRollback: ' + path + ' cooldown maturity reversal skipped on schema gap errno ' + e.errno);
    }
    await db.doQuery('RELEASE SAVEPOINT ' + savepoint);
    return tickIds;
}

// The two paths touch different unstake tables and match ledger rows only through them, so their
// order does not change the result.
async function reverseCooldownMaturities(db, blockIndex, network, coin){
    const statusIds = {};
    try {
        statusIds.completed = await db.getStatusId('completed');
        statusIds.valid = await db.getStatusId('valid');
    } catch(e){
        if(!isSchemaGapError(e)) throw e;
        return [];
    }
    if(statusIds.completed === null || statusIds.valid === null) return [];
    const gasTick = gasTickSymbol();
    const deleteReleases = gateRegistry.activeAt(MATURITY_ESCROW_REVERSAL_KEY, network, coin, Number(blockIndex), null);
    const tickIds = await runMaturityPath(db, 'contract', () =>
        reverseContractMaturities(db, statusIds, blockIndex, deleteReleases));
    if(gasTick) tickIds.push(...await runMaturityPath(db, 'capability', () =>
        reverseCapabilityMaturities(db, gasTick, statusIds, blockIndex, deleteReleases)));
    return tokenRefold.unionTickIds(tickIds);
}

class ClientRollback {

    constructor(db, util, coin, network) {
        initializeDependencies(this, db, util);
        initializeNetwork(this, network);
        initializeCoin(this, coin);
        initializeRollbackTables(this);
        initializeDecoderBlockTables(this);
        initializeDecoderTxScopedTables.call(this);
    }

    // Roll back all data at or after the given block_index.
    // Branches on db.dbType: decoder has a different table layout (no actions,
    // no balances, tx-scoped tables instead of action-scoped) and no
    // contract_emissions / sync_meta.
    async rollback(block_index){
        let dbType = (this.db && this.db.dbType) || 'indexer';
        if(dbType === 'decoder'){
            return this.rollbackDecoder(block_index);
        }
        return this.rollbackIndexer(block_index);
    }

    // Highest surviving id of an index lookup table, 0 when empty (the source's maxId rule).
    async readSurvivingMaxId(table){
        let rows = await this.db.doQuery('SELECT MAX(id) AS max_id FROM ' + table, []);
        return rows && rows[0] && rows[0].max_id != null ? rows[0].max_id : 0;
    }

    // Indexer rollback (original behaviour)
    async rollbackIndexer(block_index){
        let timer = this.util.startTimer();
        logger.info('Starting indexer rollback to block ' + block_index + '...');

        // rethrow, not the fail-soft default: this read runs BEFORE beginTransaction, where
        // doQuery logs a query error and returns [], so a deadlock/lock-wait/connection drop
        // arrives as firstActionIndex === null - indistinguishable from "no actions in range".
        // Every action-scoped delete below is gated on that null while the blockTables and
        // indexTables sweeps run unconditionally and commit, so the swallowed fault would
        // commit a PARTIAL ledger rollback. Throwing here aborts before any delete and lets
        // ClientSync's reorg-rollback-failed catch record the durable halt. The source twin
        // carries the same note (xchain-indexer/src/rollback/read_phase.js).
        let firstActionIndex = await this.db.getFirstActionIndex(block_index, null, { rethrow: true });

        const statsEnabled = envConfig.statsReadModelEnabledFromEnv() &&
            this.db && typeof this.db.getLastBlock === 'function' &&
            typeof this.db.doQueryStrict === 'function';
        const statsCtx = { coin: this.coin, network: this.network };
        let collectedStats = null;
        if(statsEnabled){
            const storedTip = await this.db.getLastBlock(null, { rethrow: true });
            collectedStats = await stats.collectRange(
                this.db, block_index, storedTip, statsCtx);
        }

        // Truncation floor, read BEFORE the transaction opens (getSyncState may run its
        // one-time CREATE TABLE, and DDL inside a transaction implicitly commits in
        // MariaDB, which would break this rollback's atomicity). A truncated replica
        // holds only [base..tip] of `orders`/`order_matches`, so the pair-scoped market
        // sweep below cannot tell "no order ever existed" from "the order predates my
        // floor"; it is skipped there rather than deleting a market the source keeps.
        // Guarded on the method existing, mirroring ClientSync.persistBootstrapBase,
        // so db instances without the durable store degrade to full-history behaviour.
        // rethrow, as the first-action read above: a fault read as "unset" would run the
        // COINPay re-derive and the market sweep on a truncated replica's partial history.
        let truncatedReplica = false;
        let bootstrapBase = null;
        if(this.db && typeof this.db.getSyncState === 'function'){
            bootstrapBase = await this.db.getSyncState(
                'bootstrap_base:' + ((this.db && this.db.dbType) || 'indexer'), { rethrow: true });
            truncatedReplica = (bootstrapBase !== null && bootstrapBase !== undefined &&
                parseInt(bootstrapBase, 10) > 0);
        }
        let escrowFloorActionIndex = null;
        if(truncatedReplica){
            let floor = await this.db.getFirstActionIndex(
                parseInt(bootstrapBase, 10), null, { rethrow: true });
            escrowFloorActionIndex = floor === null || floor === undefined
                ? Number.MAX_SAFE_INTEGER : floor;
        }

        // Pairs whose orders/matches this rollback is about to orphan, collected BEFORE
        // the dataTables delete removes those rows (mirror of the `markets` array the
        // source builds in xchain-indexer/src/rollback/read_phase.js). Consumed by the IDX-2 sweep
        // further down. A NULL tick id is the side that IS the native coin; it maps to
        // the 0 sentinel `markets` keys it under rather than being dropped, because the
        // source collects those pairs and the two sets have to agree.
        let affectedMarketPairs = [];
        if(firstActionIndex !== null && !truncatedReplica){
            try {
                // rethrow, not the fail-soft default: this read is also pre-transaction, where
                // doQuery returns [] on a query error, so the errno guard in the catch below
                // could never see the deadlock/lock-wait/connection drop it claims to escalate
                // - the sweep would just find zero pairs and silently leave the `markets` rows
                // this reorg orphaned, which no downstream guard detects.
                let rows = await this.db.doQuery(
                    "SELECT DISTINCT COALESCE(give_tick_id,0) AS tick1_id, COALESCE(get_tick_id,0) AS tick2_id FROM orders " +
                    "WHERE action_index >= ? " +
                    "UNION " +
                    "SELECT DISTINCT COALESCE(give_tick_id,0) AS tick1_id, COALESCE(get_tick_id,0) AS tick2_id FROM order_matches " +
                    "WHERE action_index >= ?",
                    [firstActionIndex, firstActionIndex], null, { rethrow: true });
                for(let row of (rows || [])){
                    let t1 = Number(row.tick1_id), t2 = Number(row.tick2_id);
                    if(!affectedMarketPairs.some(p => (p.tick1_id === t1 && p.tick2_id === t2) ||
                                                     (p.tick1_id === t2 && p.tick2_id === t1)))
                        affectedMarketPairs.push({ tick1_id: t1, tick2_id: t2 });
                }
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip:
                // the sweep below then has nothing to do. Everything else (deadlock, lock-wait,
                // connection drop) aborts here, before the transaction opens.
                if(!isSchemaGapError(e)) throw e;
            }
        }

        await this.db.beginTransaction();
        try {
            // Delete from contract_emissions first (references contract_executions)
            if(firstActionIndex !== null){
                try {
                    await this.db.doQuery(
                        `DELETE FROM contract_emissions WHERE execution_index IN
                            (SELECT action_index FROM contract_executions WHERE action_index >= ?)`,
                        [firstActionIndex]
                    );
                } catch(e){
                    // Only errno 1146 (table missing on older replica schemas) is a
                    // benign skip. Transient/operational faults (deadlock 1213,
                    // lock-wait 1205, connection drop) must abort the reorg-reset so
                    // the outer catch rolls back and retries cleanly, matching every
                    // sibling statement below. Swallowing them here would commit a
                    // partial rollback (orphaned contract_emissions on a consensus table).
                    if(e.errno !== 1146) throw e;
                }
            }

            // ── In-place column resets (mirror xchain-indexer/src/rollback/index.js restoreInPlaceFlips) ──
            // The source indexer's rollback runs in-place UPDATEs on SURVIVING rows to undo
            // stamps that orphaned blocks wrote on them. Every reset in the block below is
            // block-keyed (a stamp at or above block_index), so it runs whether or not the
            // orphaned range holds an actions row: a block pass can write these stamps in a
            // block that mints none (the BET deadline latch stamps bet_feeds.closed_block, the
            // DELEGATE v1 materialization journals a key rotation, a rollcall eviction stamps
            // delegations), and an action-free orphaned range leaves firstActionIndex null.
            // Skipping them there left the surviving rows flipped on the replica while a fresh
            // node held them open, a consensus-affecting split. Each is a no-op when nothing
            // was flipped. The DELETE loops below only drop orphaned-RANGE rows, so these
            // resets run BEFORE the deletes, matching the source order.
            //
            // NOTE: the source ALSO re-NULLs deactivation_block on
            // stakes/delegations/contract_stakes/contract_delegations. Those resets key on
            // ACTIVATION_DELAY_BLOCKS, which is a frozen per-chain node-local consensus
            // constant (never hub-overlaid; the indexer's mergeHubParams overlay is empty
            // for consensus params), so the replica now holds it via consensus-constants.js
            // and mirrors all four resets below.
            {
                // tokens.escrow_action_index (the ownership-escrow gate) is RE-DERIVED below,
                // AFTER the dataTables delete (mirror of xchain-indexer/src/rollback/rederive.js), a range
                // reset here would only handle the SET direction (offer orphaned), not the CLEAR
                // direction (a surviving offer whose release was orphaned).

                // attests (ATTEST v0 request): an orphaned v1 response / v2 expiry
                // flipped a surviving request out of 'pending'. Reset it (keyed on
                // resolved_block so BOTH flip paths reset) so a re-applied response is not
                // rejected as already-resolved and the pending-only deadline sweep can
                // re-synthesize the v2 row.
                try {
                    await this.db.doQuery(
                        "UPDATE attests SET request_status = 'pending', resolved_block = NULL " +
                        "WHERE version = 0 AND request_status IN ('fulfilled', 'errored', 'expired') AND resolved_block >= ?",
                        [block_index]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // xcalls (XCALL v0 request): an orphaned result callback / deadline
                // expiry flipped a surviving request terminal. Reset so a re-applied
                // result is not silently lost to the already-resolved interlock (and an
                // expiry re-arms).
                try {
                    await this.db.doQuery(
                        "UPDATE xcalls SET request_status = 'pending', result_status = NULL, " +
                        "result_payload = NULL, resolved_block = NULL, callback_action_index = NULL " +
                        "WHERE version = 0 AND request_status IN ('completed', 'expired') AND resolved_block >= ?",
                        [block_index]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // polls (VOTE v0): an orphaned VOTE v2 finalization flipped a surviving
                // poll (created in an earlier block) terminal IN PLACE. The generic
                // action_index delete below drops the v2's poll_results / escrow-release
                // rows, but cannot re-open the surviving polls row. Reset it (keyed on
                // resolved_block, which the finalize sweep stamps) so the replica matches
                // the source's re-opened poll and a re-streamed finalization upserts
                // cleanly. Mirrors xchain-indexer/src/rollback/in_place_flips.js's polls re-open block.
                try {
                    await this.db.doQuery(
                        "UPDATE polls SET poll_status = 'open', winning_option = NULL, total_weight = NULL, " +
                        "total_voters = NULL, quorum_met = NULL, min_voters_met = NULL, " +
                        "fail_reason = NULL, decided_early = NULL, effective_close_block = NULL, " +
                        "finalized_action_index = NULL, resolved_block = NULL, " +
                        "deposit_resolved = NULL, callback_execute_action_index = NULL, " +
                        "callback_due_block = NULL " +
                        "WHERE poll_status IN ('finalized', 'failed_quorum') AND resolved_block >= ?",
                        [block_index]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    // callback_due_block rides the single mirrored statement (source-text parity),
                    // so a replica whose schema predates it skips the WHOLE re-open; accepted
                    // because the schema reconcile (db.js) adds source columns before rows stream.
                    if(!isSchemaGapError(e)) throw e;
                }

                // polls timelock: a DEFERRED binding-callback fire whose due block is
                // orphaned while the finalization itself survives (resolved_block below
                // the reorg point, callback_due_block at/above it). The injected EXECUTE
                // is deleted generically with the orphaned range; re-NULL the fired marker
                // so the source's sweep re-fires deterministically when the due block
                // replays and the re-carried updated_rows row upserts cleanly. The stamped
                // callback_due_block itself is derived state (resolved_block + delay) from
                // a surviving v2, so it stays. Mirrors xchain-indexer/src/rollback/in_place_flips.js.
                try {
                    await this.db.doQuery(
                        "UPDATE polls SET callback_execute_action_index = NULL " +
                        "WHERE poll_status IN ('finalized', 'failed_quorum') " +
                        "AND callback_due_block >= ? AND callback_execute_action_index IS NOT NULL",
                        [block_index]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // BET in-place flip resets ( P4): the updated_rows BET classes
                // carried surviving bet_feeds / bets rows latched, terminal-flipped or
                // settled in the now-orphaned range; the action-scoped delete below
                // cannot un-flip them. Mirrors xchain-indexer/src/rollback/in_place_flips.js's BET
                // reset block byte-for-byte in predicate order: (a) terminal feeds
                // whose latch survives go back to 'closed'; (b) terminal feeds with
                // no surviving latch go back to 'open'; (c) orphaned latches clear
                // last; then settled bets re-open. Statuses resolve through the
                // replicated index_statuses rows (JOIN misses are no-ops pre-BET).
                try {
                    await this.db.doQuery(
                        "UPDATE bet_feeds f JOIN index_statuses cs ON (cs.status = 'closed') " +
                        "SET f.feed_status_id = cs.id, f.terminal_block = NULL " +
                        "WHERE f.terminal_block >= ? AND f.closed_block IS NOT NULL AND f.closed_block < ?",
                        [block_index, block_index]
                    );
                    await this.db.doQuery(
                        "UPDATE bet_feeds f JOIN index_statuses os ON (os.status = 'open') " +
                        "SET f.feed_status_id = os.id, f.terminal_block = NULL " +
                        "WHERE f.terminal_block >= ? AND (f.closed_block IS NULL OR f.closed_block >= ?)",
                        [block_index, block_index]
                    );
                    await this.db.doQuery(
                        "UPDATE bet_feeds f JOIN index_statuses os ON (os.status = 'open') " +
                        "SET f.feed_status_id = os.id, f.closed_block = NULL " +
                        "WHERE f.closed_block >= ?",
                        [block_index]
                    );
                    await this.db.doQuery(
                        "UPDATE bets b JOIN index_statuses os ON (os.status = 'open') " +
                        "SET b.bet_status_id = os.id, b.settled_block = NULL " +
                        "WHERE b.settled_block >= ?",
                        [block_index]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    if(!isSchemaGapError(e)) throw e;
                }

                // contract_slash_debits restore: an orphaned SLASH reduced
                // contract_stakes/contract_unstakes.amount IN PLACE on surviving rows (the
                // source records each debit's pre-slash `prev_amount`). The action-scoped
                // delete below drops orphaned-range rows but never re-streams the surviving
                // mutated row, so the replica keeps the slashed amount and diverges from the
                // source after a reorg. Mirror the source restore (xchain-indexer/src/db/rollback/
                // stake_restores.js restoreContractSlashAmounts): copy back the HIGHEST orphaned
                // `prev_amount` per row.
                // The restored value is a pure string copy, byte-identical to the source (no
                // arithmetic on the amount itself). Keys only on block_index/stake_action_index,
                // so it ports cleanly (no ACTIVATION_DELAY_BLOCKS dependency).
                //
                // The debits on one stake row form a strictly decreasing chain and the orphaned
                // range is a suffix of it, so the maximum `prev_amount` IS the value the row held
                // before the first orphaned debit. Position columns alone cannot express that
                // order, because a re-entrant nested EXECUTE slashes FIRST under a HIGHER
                // action_index than its parent frame. (execution_index, slash_position) stays as
                // the tiebreak for numerically equal amounts, NOT the AUTO_INCREMENT `id`.
                // This MUST byte-match the source indexer or a reorg retracting a block with
                // ≥2 contract slashes on one stake row restores a divergent amount on the
                // replica vs the source (stake-weight fork).
                for(let slashTbl of ['contract_stakes', 'contract_unstakes']){
                    try {
                        //<CONTRACT-SLASH-RESTORE-SQL>
                        await this.db.doQuery(
                            "UPDATE " + slashTbl + " t " +
                            "JOIN contract_slash_debits d ON d.stake_action_index = t.action_index " +
                            "SET t.amount = d.prev_amount " +
                            "WHERE d.target_table = ? AND d.block_index >= ? " +
                            "AND NOT EXISTS (" +
                            "  SELECT 1 FROM contract_slash_debits e " +
                            "  WHERE e.target_table = d.target_table " +
                            "    AND e.stake_action_index = d.stake_action_index " +
                            "    AND e.block_index >= ? " +
                            "    AND (CAST(e.prev_amount AS DECIMAL(60,18)) > CAST(d.prev_amount AS DECIMAL(60,18)) " +
                            "         OR (CAST(e.prev_amount AS DECIMAL(60,18)) = CAST(d.prev_amount AS DECIMAL(60,18)) " +
                            "             AND (e.block_index < d.block_index " +
                            "                  OR (e.block_index = d.block_index " +
                            "                      AND (e.execution_index < d.execution_index " +
                            "                           OR (e.execution_index = d.execution_index " +
                            "                               AND e.slash_position < d.slash_position)))))))",
                            [slashTbl, block_index, block_index]
                        );
                        //</CONTRACT-SLASH-RESTORE-SQL>
                    } catch(e){
                        // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                        // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                        if(!isSchemaGapError(e)) throw e;
                    }
                }

                // contract_delegation_rotations restore: an orphaned DELEGATE v1 materialization
                // rewrote contract_stakes.signing_pubkey_id IN PLACE on surviving rows (the
                // source journals each rewrite's pre-rotation key). Same gap as the slash
                // restore above: the action-scoped delete drops orphaned-range rows but never
                // re-streams the surviving mutated row, so the replica would keep the rotated
                // key while the source reverts to the original, and the key on that row is what
                // the VM stake snapshot, the UNSTAKE aggregate and the SLASH deduction all read.
                // Mirror the source restore (xchain-indexer/src/db/rollback/stake_restores.js): copy back the EARLIEST
                // orphaned rotation's `prev_signing_pubkey_id` per row, tiebreaking a same-block
                // pair on delegation_action_index (replay-stable) and NEVER on the
                // AUTO_INCREMENT `id`. Pure id copy, byte-identical to the source.
                for(let rotTbl of ['contract_stakes', 'contract_unstakes']){
                    try {
                        await this.db.doQuery(
                            "UPDATE " + rotTbl + " t " +
                            "JOIN contract_delegation_rotations r ON r.stake_action_index = t.action_index " +
                            "SET t.signing_pubkey_id = r.prev_signing_pubkey_id " +
                            "WHERE r.target_table = ? AND r.block_index >= ? " +
                            "AND NOT EXISTS (" +
                            "  SELECT 1 FROM contract_delegation_rotations e " +
                            "  WHERE e.target_table = r.target_table " +
                            "    AND e.stake_action_index = r.stake_action_index " +
                            "    AND e.block_index >= ? " +
                            "    AND (e.block_index < r.block_index " +
                            "         OR (e.block_index = r.block_index " +
                            "             AND e.delegation_action_index < r.delegation_action_index)))",
                            [rotTbl, block_index, block_index]
                        );
                    } catch(e){
                        // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                        // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                        if(!isSchemaGapError(e)) throw e;
                    }
                }

                // capability_slash_debits restore (WI-2 bump 2): the capability-stake twin
                // of the contract restore above. An orphaned SLASH burned stakes/unstakes.amount
                // IN PLACE on surviving rows; copy back the EARLIEST orphaned debit's verbatim
                // prev_amount per row. Same shape/keys as the contract path; mirrors the source
                // indexer (xchain-indexer/src/db/rollback/stake_restores.js).
                //
                // Same-block tiebreak is slash_action_index (the deterministic, replay-stable
                // wire-SLASH action_index), NOT AUTO_INCREMENT `id`; must byte-match the source
                // indexer or a reorg retracting a block with ≥2 capability slashes on one stake
                // row restores a divergent amount on the replica vs the source (stake-weight fork).
                for(let slashTbl of ['stakes', 'unstakes']){
                    try {
                        await this.db.doQuery(
                            "UPDATE " + slashTbl + " t " +
                            "JOIN capability_slash_debits d ON d.stake_action_index = t.action_index " +
                            "SET t.amount = d.prev_amount " +
                            "WHERE d.target_table = ? AND d.block_index >= ? " +
                            "AND NOT EXISTS (" +
                            "  SELECT 1 FROM capability_slash_debits e " +
                            "  WHERE e.target_table = d.target_table " +
                            "    AND e.stake_action_index = d.stake_action_index " +
                            "    AND e.block_index >= ? " +
                            "    AND (e.block_index < d.block_index " +
                            "         OR (e.block_index = d.block_index AND e.slash_action_index < d.slash_action_index)))",
                            [slashTbl, block_index, block_index]
                        );
                    } catch(e){
                        // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                        // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                        if(!isSchemaGapError(e)) throw e;
                    }
                }

                // The anchor_reward_reconcile_log restore (RB-ANCHOR) was here; it now runs
                // UNCONDITIONALLY just past this guard's close, mirroring the source twin's
                // RB-ANCHOR-NULL placement. The BTC-side derive (anchor_reward_derive.js)
                // performs the reconcile with a NULL anchor action index, so an orphaned range
                // whose only reward work was a derive-side reconcile leaves firstActionIndex
                // null and would skip the restore while the deletes below still ran.

                // deactivation_block re-NULL, mirror of xchain-indexer/src/rollback/in_place_flips.js.
                // Orphaned UNSTAKE / DELEGATE-revoke actions stamped deactivation_block =
                // actionBlock + activationDelay IN PLACE on surviving parent stake/delegation
                // rows (created by a much earlier STAKE/DELEGATE in a surviving block). The
                // action-scoped delete below drops the orphaned action row but cannot undo
                // that in-place UPDATE, so without this reset the surviving parent keeps a
                // non-NULL deactivation_block; every active-set read gates on
                // (deactivation_block IS NULL OR deactivation_block > currentBlock), so once
                // the new chain passes the stale value the staker silently drops out on the
                // replica while the source (and a from-genesis replay) keeps it active, a
                // consensus-affecting divergence. The reset is PRECISE: we match the EXACT
                // value an orphaned action wrote (orphanBlock + activationDelay), never a
                // blanket >= block_index, so legitimately-earned earlier deactivations are
                // preserved. Keyed identically to the source (this.activationDelay holds the
                // frozen per-chain ACTIVATION_DELAY_BLOCKS).
                let activationDelay = this.activationDelay;
                if(activationDelay == null){
                    // No coin supplied at construction (legacy/test path). Skip rather than
                    // run with a wrong value, but warn since on a real replica this would
                    // silently reintroduce the deactivation-block sync divergence.
                    logger.warn('ClientRollback: deactivation_block re-NULL mirror skipped (no coin supplied)');
                } else {

                // stakes ← orphaned unstakes (capability staking)
                try {
                    await this.db.doQuery(
                        "UPDATE stakes s " +
                        "JOIN unstakes u ON u.signing_pubkey_id = s.signing_pubkey_id " +
                        "SET s.deactivation_block = NULL " +
                        "WHERE u.block_index >= ? " +
                        "  AND s.deactivation_block IS NOT NULL " +
                        "  AND s.deactivation_block = u.block_index + ?",
                        [block_index, activationDelay]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // delegations ← orphaned DELEGATE-revoke and ROLLCALL-eviction stamps, mirror of
                // xchain-indexer/src/rollback/in_place_flips.js. The revoke stopped writing a child delegations
                // row at the DELEGATE_REVOKE_NO_REINSERT flag-day (actions/delegate.js), and a
                // ROLLCALL eviction never wrote one, so the old self-join on that child matched
                // nothing and the surviving parent kept its stamp. Key on the value threshold
                // instead, exactly as contract_delegations does below.
                // INVARIANT: every writer of delegations.deactivation_block stamps
                // actionBlock + ACTIVATION_DELAY_BLOCKS (setDelegationDeactivation from
                // actions/delegate.js, setAllDelegationDeactivationsBySource from
                // rollcall_close.js), so a SURVIVING stamper wrote a strictly smaller value and
                // cannot be caught by this threshold. A new writer using a different offset MUST
                // update this query and its source twin.
                try {
                    await this.db.doQuery(
                        "UPDATE delegations " +
                        "SET deactivation_block = NULL " +
                        "WHERE deactivation_block IS NOT NULL " +
                        "  AND deactivation_block >= ?",
                        [Number(block_index) + activationDelay]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // contract_stakes ← orphaned contract_unstakes (contract staking, all chains).
                // Join on source_id, as the indexer does: a DELEGATE v1 rotation can leave the
                // stake and cooldown rows on different keys, so a key join misses in either order.
                try {
                    await this.db.doQuery(
                        "UPDATE contract_stakes cs " +
                        "JOIN contract_unstakes cu ON cu.source_id = cs.source_id " +
                        "  AND cu.target_contract_index = cs.target_contract_index " +
                        "  AND cu.tick_id = cs.tick_id " +
                        "SET cs.deactivation_block = NULL " +
                        "WHERE cu.block_index >= ? " +
                        "  AND cs.deactivation_block IS NOT NULL " +
                        "  AND cs.deactivation_block = cu.block_index + ?",
                        [block_index, activationDelay]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // contract_delegations ← orphaned DELEGATE v3 contract-revokes. No child row
                // exists (pure in-place UPDATE), so key on the value threshold: anything at or
                // above block_index + activationDelay was stamped by an orphaned revoke (any
                // surviving revoke stamps a strictly smaller value).
                try {
                    await this.db.doQuery(
                        "UPDATE contract_delegations " +
                        "SET deactivation_block = NULL " +
                        "WHERE deactivation_block IS NOT NULL " +
                        "  AND deactivation_block >= ?",
                        [Number(block_index) + activationDelay]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }
                } // end deactivation_block mirror (activationDelay present)

                // Cooldown-maturity reversal runs outside this block (see below, after it closes):
                // the legacy maturity path mutates a surviving row with no actions row.
            }

            // anchor_reward_reconcile_log restore (RB-ANCHOR): mirror of
            // xchain-indexer/src/rollback/purge.js. An orphaned anchor reconcile DELETEd loser
            // validator_rewards rows from earlier SURVIVING blocks (block_index =
            // SNAPSHOT_BLOCK) and pre-imaged them in the replicated anchor_reward_reconcile_log
            // keyed to the reconcile's (ANCHOR) block. The generic block delete below drops the
            // log rows but never re-creates the losers, so re-INSERT those whose original
            // earn-block (reward_block_index) survives the reorg (< block_index). amount is the
            // frozen consensus reward constant per round, so INSERT IGNORE is value-stable and
            // idempotent whether or not the source's forward DELETE reached this replica. Runs
            // BEFORE the generic delete so the log rows still exist. A loser whose
            // MATERIALIZATION block (reward_derive_block_index) is itself inside the
            // orphaned range is NOT restored: its earn-block survives, but a replay to
            // reorg_block-1 never derived it, so restoring it would mint an orphan.
            // round_qualifier rides the pre-image like every other key column (the twin
            // at xchain-indexer/src/db/rollback/purge.js carries it in both the column list and the
            // projection): it is part of the reward's UNIQUE identity, snapshot_block for
            // the archive leg whose round_reference is a reissuable hub counter. Dropped,
            // the restore re-INSERTs the loser under the schema default 0, a DIFFERENT row
            // from the one the reconcile deleted, which either collides with whatever
            // legacy row already holds that key and is swallowed by INSERT IGNORE, or
            // lands as a wrong-identity duplicate. Either way the real loser stays
            // unrestored and the replica forks SUM(validator_rewards) from the source.
            //
            // Runs UNCONDITIONALLY, OUTSIDE the firstActionIndex guard above (RB-ANCHOR-NULL),
            // exactly as the source twin does. The reconcile has two callers and only the DOGE
            // ANCHOR handler mints an actions row; the BTC-side derive (anchor_reward_derive.js)
            // passes a NULL action index because the attested rows arrive over the mirror. So a
            // BTC reorg over a range whose only reward work was a derive-side reconcile leaves
            // firstActionIndex null, while the generic blockTables loop below still drops
            // anchor_reward_reconcile_log and the derive_block_index delete below still drops
            // the replacement winner: gated, the earlier winner would be deleted and never
            // restored. Keyed entirely on block heights (no action-index term) and a no-op when
            // the log holds nothing in range, so the unconditional path costs one query.
            try {
                await this.db.doQuery(
                    "INSERT IGNORE INTO validator_rewards " +
                    "(source_id, signing_pubkey_id, reward_type, round_reference, round_qualifier, amount, block_index, derive_block_index) " +
                    "SELECT d.source_id, d.signing_pubkey_id, d.reward_type, d.round_reference, " +
                    "       d.round_qualifier, " +
                    "       d.amount, d.reward_block_index, d.reward_derive_block_index " +
                    "  FROM anchor_reward_reconcile_log d " +
                    " WHERE d.block_index >= ? AND d.reward_block_index < ? " +
                    "   AND (d.reward_derive_block_index IS NULL OR d.reward_derive_block_index < ?)",
                    [block_index, block_index, block_index]
                );
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // Reverse orphaned cooldown-maturity completions, mirror of
            // xchain-indexer/src/rollback/cooldown_maturities.js reverseCooldownMaturities. When a capability/contract
            // UNSTAKE cooldown matures, processCooldownCompletions writes a refund credit and a
            // negative escrow release carrying the unstake's OWN (earlier-block) action_index,
            // then flips the surviving unstake row's status_id to 'completed' IN PLACE. All three
            // effects live on rows whose action_index < firstActionIndex, so the dataTables delete
            // below can't touch them; the ledger rows have no block_index and can't be range-deleted.
            // In the LEGACY attribution era the
            // maturity block mints NO actions row, so an orphaned range containing only such a
            // maturity leaves firstActionIndex null - this MUST run unconditionally (outside the
            // guard) or the replica keeps a phantom refund + stuck 'completed' unstake that the
            // re-maturity sweep skips forever, diverging from the source (which now reverses it on
            // every rollback). Predicates key only on cooldown_end_block/block_index; the GAS tick
            // (capability refund) is the frozen consensus constant, never a hub poll. rebuildBalances
            // below recomputes wholesale, while the affected ticks feed the metadata refold set.
            // Runs BEFORE the dataTables delete.
            const cooldownRefoldTickIds = await reverseCooldownMaturities(
                this.db, block_index, this.network, this.coin);

            // Restore the surviving chunked archive head (v1, or a legacy v3 fold row) stamped by an orphaned final chunk.
            // Journaled heads recover their prior status; legacy heads become unverified.
            // This must run before the orphaned action rows are deleted below.
            if(firstActionIndex !== null){
                try {
                    // Author scope, flag-day gated per network (see the gate row); mirror of
                    // the source indexer's term. Rationale and the arming precondition live in
                    // src/consensus/gates/archive_rollback_author_scope_gate.js.
                    let authorScope = archiveAuthorScopeJoin(block_index, this.network);
                    const unverifiedStatusId = await this.db.getStatusId('unverified', { rethrow: true });
                    if(unverifiedStatusId === null){
                        const stuckHeads = await this.db.doQuery(
                            "SELECT p.action_index FROM anchor_actions p " +
                            "JOIN index_statuses ps ON ps.id = p.status_id AND ps.status = 'invalid_archive' " +
                            "JOIN anchor_actions c ON c.version = 2 AND c.match_batch_seq = p.match_batch_seq AND c.action_index >= ? " +
                            "JOIN index_statuses cs ON cs.id = c.status_id AND cs.status = 'valid' " +
                            authorScope +
                            "WHERE " + archiveHeadPickPredicate('p') +
                            " AND " + chunkedArchiveHeadPredicate('p') +
                            " AND p.action_index < ? AND " + archiveHeadPredicate('p') +
                            " AND p.pre_archive_status_id IS NULL",
                            [firstActionIndex, foldArchiveHeadFloor(this.network, 'DOGE'), firstActionIndex]);
                        if(stuckHeads.length){
                            logger.error('rollback: archive heads ' + stuckHeads.map(row => row.action_index).join(', ') +
                                " remain invalid_archive because this replica lacks the source's unverified status row; " +
                                'a snapshot re-sync is required to converge');
                        }
                    }
                    await this.db.doQuery(
                        "UPDATE anchor_actions p " +
                        "JOIN index_statuses ps ON ps.id = p.status_id AND ps.status = 'invalid_archive' " +
                        "JOIN anchor_actions c ON c.version = 2 AND c.match_batch_seq = p.match_batch_seq AND c.action_index >= ? " +
                        "JOIN index_statuses cs ON cs.id = c.status_id AND cs.status = 'valid' " +
                        authorScope +
                        "LEFT JOIN index_statuses us ON us.status = 'unverified' " +
                        "SET p.status_id = COALESCE(p.pre_archive_status_id, us.id), p.pre_archive_status_id = NULL " +
                        "WHERE " + archiveHeadPickPredicate('p') +
                        " AND " + chunkedArchiveHeadPredicate('p') +
                        " AND p.action_index < ? AND " + archiveHeadPredicate('p') +
                        " AND COALESCE(p.pre_archive_status_id, us.id) IS NOT NULL",
                        // Bind in SQL order: the chunk join, the pick predicate's fold floor, then the parent bound.
                        [firstActionIndex, foldArchiveHeadFloor(this.network, 'DOGE'), firstActionIndex]);
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // Restore an ATTEST v5 batch head that an orphaned v6 continuation flipped IN
            // PLACE on a surviving row, mirror of xchain-indexer/src/rollback/batch_heads.js. The exact
            // shape of the archive reset above, on the batch rail, for the same reason: the
            // completing chunk reassembles the window and, on a body or quorum failure, stamps
            // the verdict on the head (a row created in an earlier, surviving block). Deleting
            // the orphaned chunk cannot undo that stamp, and the damage is worse than a stale
            // verdict: the batch-chunk reader accepts status 'valid' only, so the head goes
            // missing from its OWN chunk set, a re-mined continuation rejoins a headless batch,
            // and the window is permanently dead on this replica. The forward channel
            // (updated_rows.js class 5b) actively ships the stamp to every follower, so without
            // this reset every follower that reorgs across a completing chunk diverges.
            //
            // ONLY A MARKED STAMP IS RESTORED, and that is the whole safety argument. A blanket
            // "reset every non-valid head joined to an orphaned chunk" is UNSAFE: a head can be
            // terminal because it was terminal AT WRITE TIME (a duplicate head for the
            // publisher's own window, a foreign network, a single-chunk head that failed its own
            // quorum), and restoring one revives a head that was never valid, giving two live
            // heads for one window. Match on ATTEST_BATCH_COMPLETION_STAMP only. 'valid' is then
            // not a guess either: a head reaches the stamp only by coming back from a
            // status='valid' chunk read, so 'valid' is the one value the flip could have
            // overwritten.
            //
            // Publisher scope is UNCONDITIONAL with no flag day, unlike the archive twin above:
            // batch identity has been (key, author) since the rail shipped, so this scope has
            // never been wider than the live path's. Scoped on actions.source_id rather than the
            // resolved address (both rows are local, the ids are exact, and the address column
            // is a case-folding collation); an unresolvable author on either side is a NULL that
            // no equality matches, so it authenticates nothing rather than everything.
            //
            // Encoding scope: the chunk must declare the head's own chunk count and body CRC, the
            // identity the forward reassembly reads, so a republish of the same window in another
            // encoding can never revive a head whose own completing chunk survives.
            //
            // Runs BEFORE the dataTables delete, while both rows are still present. The three
            // version/stamp constants are imported from updated_rows/table_specs.js so the forward carry and
            // this reverse reset cannot drift apart; the twin to change in lockstep is
            // xchain-indexer/src/db/rollback/batch_heads.js.
            if(firstActionIndex !== null){
                try {
                    await this.db.doQuery(
                        "UPDATE attests p " +
                        "JOIN index_statuses ps ON ps.id = p.status_id AND ps.status LIKE ? " +
                        "JOIN actions pa ON pa.action_index = p.action_index " +
                        "JOIN attests c ON c.request_id = p.request_id " +
                        "  AND c.version = " + ATTEST_BATCH_CONTINUATION_VERSION + " " +
                        "  AND c.batch_chunk_index IS NOT NULL AND c.action_index >= ? " +
                        "  AND c.batch_total_chunks = p.batch_total_chunks AND c.batch_crc32 = p.batch_crc32 " +
                        "JOIN index_statuses cs ON cs.id = c.status_id AND cs.status = 'valid' " +
                        "JOIN actions ca ON ca.action_index = c.action_index AND ca.source_id = pa.source_id " +
                        "JOIN index_statuses vs ON vs.status = 'valid' " +
                        "SET p.status_id = vs.id " +
                        "WHERE p.version = " + ATTEST_BATCH_HEAD_VERSION + " AND p.batch_chunk_index = 0 " +
                        "  AND p.action_index < ?",
                        ['%' + ATTEST_BATCH_COMPLETION_STAMP, firstActionIndex, firstActionIndex]);
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // Ticks named by ticker-bearing rows in the orphaned range, collected with
            // the source rollback's joins while those rows still exist.
            let refoldTickIds = [];
            if(firstActionIndex !== null){
                try {
                    refoldTickIds = await tokenRefold.collectRefoldTickIds(this.db, firstActionIndex,
                        this.dataTables, { network: this.network, coin: this.coin, blockIndex: block_index });
                } catch(e){
                    if(!isSchemaGapError(e)) throw e;
                }
            }
            refoldTickIds = tokenRefold.unionTickIds(refoldTickIds, cooldownRefoldTickIds);

            if(firstActionIndex !== null){
                for(let table of this.dataTables){
                    try {
                        await this.db.doQuery("DELETE FROM `" + table + "` WHERE action_index >= ?", [firstActionIndex]);
                    } catch(e){
                        // Discriminate like the bespoke resets above: swallow ONLY genuine
                        // schema gaps (1146 missing table / 1054 missing column on older or
                        // decoder-shaped replicas). A transient/operational error (deadlock
                        // 1213, lock-wait 1205, connection drop) must ABORT the whole
                        // rollback so the txn rolls back and the reorg retries, rather than
                        // committing a PARTIAL ledger rollback. These are consensus tables;
                        // the only prior backstop was the next block's VERIFY_STATE_COMMITMENT
                        // recompute, which is absent when that flag is off (truncated replicas).
                        if(!isSchemaGapError(e)) throw e;
                    }
                }

                // Mirror the source's sweepOrphanedIcons after token rows are
                // deleted. The surviving MAX(id) bound preserves icons whose
                // token lookup is missing below the replica's retained floor.
                try {
                    let tokenMax = await this.readSurvivingMaxId('tokens');
                    await this.db.doQuery('DELETE FROM icons WHERE token_id > ? AND token_id NOT IN (SELECT id FROM tokens)', [tokenMax]);
                } catch(e){
                    if(!isSchemaGapError(e)) throw e;
                }

                // Re-derive tokens.escrow_action_index AFTER the dataTables delete (mirror of
                // xchain-indexer/src/rollback/rederive.js). Orphaned offers + their append-only status rows
                // (order_statuses/swap_statuses/dispenser_statuses) are now gone, so a surviving
                // GIVE_OWNERSHIP offer whose release was orphaned has reverted to its latest
                // surviving status. Set the gate to that offer's action_index (or NULL if none
                // survives). The SQL between the ESCROW-REDERIVE-SQL markers is kept logically
                // identical with xchain-indexer/src/db/rollback/rederive.js (cross-repo drift guard in
                // test/unit/rollback_coverage.test.js) so source + replica derive byte-identical values.
                // Affected set = currently-escrowed tokens (Class A) UNION tokens with a
                // surviving still-escrowed GIVE_OWNERSHIP offer (Class B).
                try {
                    // Shared with the forward-apply path (ClientApplier) so source +
                    // replica derive byte-identical escrow gates. The marker SQL lives
                    // in rederiveEscrowGate() below (cross-repo drift guard reads it there).
                    await rederiveEscrowGate(this.db, { floorActionIndex: escrowFloorActionIndex });
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }

                // Clear tokens.bridged on every token left with no applied XBRIDGE v3 lock,
                // mirroring the source (xchain-indexer/src/rollback/rederive.js), which runs it
                // between the escrow and COINPay re-derives as here. The first lock sets the
                // bit in place on a surviving token row whose action_index is the first
                // issuance, so the generic delete cannot reach it and no forward window
                // re-sends the row. Skipped on a truncated replica: it holds only [base..tip]
                // of xbridges, so a token whose first lock sits below the floor would read as
                // never locked, and clearing it would invent a divergence.
                if(!truncatedReplica){
                    try {
                        await rederiveTokenBridged(this.db);
                    } catch(e){
                        if(!isSchemaGapError(e)) throw e;
                    }
                }

                // Reverse an orphaned COINPAY's in-place match promotion, mirroring the
                // source (xchain-indexer/src/rollback/rederive.js). Skipped on a truncated replica
                // for the same reason the pair-scoped market sweep is: the payment history
                // this derives from may sit below the local floor.
                if(!truncatedReplica){
                    try {
                        await rederiveCoinpayMatchStatus(this.db);
                    } catch(e){
                        if(!isSchemaGapError(e)) throw e;
                    }
                }
            }

            for(let table of this.blockTables){
                try {
                    await this.db.doQuery("DELETE FROM `" + table + "` WHERE block_index >= ?", [block_index]);
                } catch(e){
                    // Swallow only schema gaps (see the dataTables loop); a transient error
                    // must abort the rollback rather than leave block-scoped consensus rows
                    // (blocks/transactions/slash_events/state_tree_roots) half-deleted.
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // validator_rewards MATERIALIZATION-block delete, mirror of
            // xchain-indexer/src/rollback/purge.js. The loop above scopes on block_index,
            // which for a reward is its EARN block. A derived writer (the BTC-side
            // anchor/archive derivation, the ROLLCALL close's rollcall_publish, a recovery
            // restore) earns at an earlier block but writes the row while processing a later
            // one, stamped derive_block_index, so a reorg into that gap orphans the block that
            // minted the reward while leaving its earn-block below the delete's scope. The replica must drop exactly the rows the source drops or
            // its COLLECT rail reads a different SUM(validator_rewards). NULL (every same-block
            // writer) is never matched. Runs BEFORE the index-lookup deletes below, which
            // require no surviving row to reference an id they remove.
            try {
                await this.db.doQuery('DELETE FROM validator_rewards WHERE derive_block_index >= ?', [block_index]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip:
                // such a replica holds no derived reward either. All other errors (deadlock,
                // lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // Roll back the index id lookups (index_addresses / index_tickers), mirroring
            // the source indexer's rollback (xchain-indexer/src/rollback/purge.js). These tables
            // are replicated VERBATIM by id (ClientApplier copies the server's ids), so the
            // replica must delete the same orphaned-block id rows the source deletes; the
            // forward stream then re-introduces them under their reproduced ids. Once an
            // address/ticker can be referenced on the wire as ^<id>, its id is
            // consensus-relevant (resolved to a canonical string at block-hash time), so a
            // surviving orphaned id would fork the replica's checkpoint after a reorg. Rows
            // with block_index NULL (pre-migration) are never matched and left untouched.
            // MUST run after the action_index and block_index data deletes above so no
            // surviving row references a deleted id.
            for(let table of this.indexTables){
                try {
                    await this.db.doQuery("DELETE FROM `" + table + "` WHERE block_index >= ?", [block_index]);
                } catch(e){
                    // Swallow only schema gaps (missing table 1146 / lacks block_index 1054
                    // on older replicas); a transient error must abort. A surviving orphaned
                    // ^<id> row is consensus-relevant (forks the checkpoint after a reorg, per
                    // the note above), so a half-done index rollback must never commit.
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // Mirror the source indexer's orphan sweep of the two derived tables that
            // reference a rolled-back index id but are neither action_index/block_index
            // deleted above nor recomputed: markets (tick1_id/tick2_id) and pubkeys
            // (address_id). The source (xchain-indexer/src/rollback/sweeps.js) deletes these when
            // their index id no longer resolves; the replica's replication NEVER propagates
            // a deletion for them (markets upserts on the full-dump, pubkeys is INSERT
            // IGNORE), so without mirroring the sweep the source row is gone but the replica
            // keeps the orphan, and on id reclaim serves the OLD market/pubkey (a
            // non-consensus source<->replica divergence, not a fork: neither table is in the
            // block hash, the stateHash preimage, or the index-map parity checksum). After
            // the local delete the source's reproduced row pages back in cleanly (the
            // address_id/pair PK is free again). balances needs no mirror here: the replica
            // recomputes it wholesale (rebuildBalances) so the orphan never re-derives.
            //
            // Both sweeps carry the source's `> surviving MAX(id)` bound, read after the
            // index-lookup delete above: only ids the reorg took off the top of the dense
            // counter are dangling. A replica hole below MAX(id) is a missing lookup row,
            // not a rolled-back one, so its referencing row must survive as on the source.
            try {
                let tickerMax = await this.readSurvivingMaxId('index_tickers');
                await this.db.doQuery(
                    // A side that is the native coin stores 0, not a ticker id, and 0 is not
                    // a dangling reference: matching it here deleted every token/native
                    // market the source keeps, so the replica served an empty market list
                    // after any reorg. Mirrors the source's exemption exactly.
                    "DELETE FROM markets WHERE (tick1_id <> ? AND tick1_id > ? AND tick1_id NOT IN (SELECT id FROM index_tickers)) " +
                    "OR (tick2_id <> ? AND tick2_id > ? AND tick2_id NOT IN (SELECT id FROM index_tickers))",
                    [MARKET_NATIVE_TICK_ID, tickerMax, MARKET_NATIVE_TICK_ID, tickerMax]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // IDX-2 (mirror of xchain-indexer/src/rollback/sweeps.js): the dangling-tick sweep
            // above misses a market whose pair was FIRST traded only in the orphaned range
            // while both its ticks survive (issued in earlier surviving blocks). The source
            // deletes that markets row, and no replication channel can remove it from a
            // replica - markets rides the snapshot as an UPSERT full-dump (SnapshotBuilder
            // indexerFullDump), which refreshes present rows and never deletes absent ones.
            // Without this sweep a replica keeps a stale, zeroed OHLCV row that
            // xchain-explorer serves forever, invisible to every guard (markets is unhashed,
            // outside /status table counts, and verifyTableCounts only reports remote >
            // local). Scoped to the pairs this rollback orphaned, each dropped only when no
            // surviving orders/order_matches row references either orientation - the same
            // predicate the source applies.
            try {
                // Index-friendly probe: the pair ids come from `markets`, where a side with no
                // ticker is 0, while orders/order_matches store NULL for it. Each side is
                // (col=? OR (col IS NULL AND ?=0)) rather than COALESCE(col,0)=?, which wraps
                // the indexed column and forces a scan. A bare compare never found a survivor
                // for a tickerless pair, so the delete below took a live market out of the
                // replica on every reorg that touched one.
                for(let pair of affectedMarketPairs){
                    const a = pair.tick1_id, b = pair.tick2_id;
                    const probeParams = [a, a, b, b, b, b, a, a];
                    let survives = await this.db.doQuery(
                        "SELECT 1 FROM orders WHERE " +
                        "((give_tick_id=? OR (give_tick_id IS NULL AND ?=0)) AND (get_tick_id=? OR (get_tick_id IS NULL AND ?=0))) " +
                        "OR ((give_tick_id=? OR (give_tick_id IS NULL AND ?=0)) AND (get_tick_id=? OR (get_tick_id IS NULL AND ?=0))) LIMIT 1", probeParams);
                    if(!survives || survives.length === 0){
                        survives = await this.db.doQuery(
                            "SELECT 1 FROM order_matches WHERE " +
                            "((give_tick_id=? OR (give_tick_id IS NULL AND ?=0)) AND (get_tick_id=? OR (get_tick_id IS NULL AND ?=0))) " +
                            "OR ((give_tick_id=? OR (give_tick_id IS NULL AND ?=0)) AND (get_tick_id=? OR (get_tick_id IS NULL AND ?=0))) LIMIT 1", probeParams);
                    }
                    if(!survives || survives.length === 0){
                        await this.db.doQuery(
                            "DELETE FROM markets WHERE (tick1_id=? AND tick2_id=?) OR (tick1_id=? AND tick2_id=?)",
                            [pair.tick1_id, pair.tick2_id, pair.tick2_id, pair.tick1_id]);
                    }
                }
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }
            try {
                let addressMax = await this.readSurvivingMaxId('index_addresses');
                await this.db.doQuery(
                    "DELETE FROM pubkeys WHERE address_id > ? AND address_id NOT IN (SELECT id FROM index_addresses)",
                    [addressMax]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // price_snapshots anchors each round to a block via reference_block
            // (its equivalent of block_index) rather than block_index itself, so
            // it falls outside the generic blockTables loop above and needs its
            // own delete, mirroring the source indexer's rollback. Live
            // convergence on this table is hub-driven (the hub DB sync mirror
            // delivers row:deleted events), but that propagation lags the local
            // reorg, leaving the replica serving finalized rows for orphaned
            // rounds until the hub catches up. Deleting them here closes that
            // staleness window; any later hub-driven delete of an already-gone
            // row is a harmless SQL no-op.
            //
            // Note: other hub-mirrored block-anchored tables (state_checkpoints,
            // capability_snapshots) are intentionally NOT deleted here. Both are
            // append-only with supersede-by-seq / MAX-per-height read semantics,
            // so a stale row is harmless once the hub pushes a higher-seq
            // replacement. The price_snapshots delete exists because a from-genesis
            // replay never regenerates orphaned rounds, so hub re-mirror alone
            // cannot close the divergence window on this table.
            // PRICE-SNAP-1 (mirror of xchain-indexer/src/rollback/sweeps.js): reference_block is always a BTC
            // anchor height regardless of the publishing chain, so only the BTC replica can prune
            // BTC-published rounds by it. Qualify by reference_chain and run only on the BTC replica so
            // a BTC reorg never deletes an off-BTC-published round the hub still keeps (price_snapshots
            // feeds getOracleDataForVM). Delete in bounded chunks off idx_refchain_block: an unbounded
            // purge can exceed the per-statement timeout on a large mirror. A timed-out chunk is retried
            // at half size because MariaDB and MySQL roll back that statement without aborting the
            // transaction. Which matching rows each chunk takes does not matter, so no ordering is needed.
            try {
                if(this.coin === 'BTC')
                    await purgeOrphanedPriceSnapshots(this.db, block_index);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // Re-NULL delegation stamps a ROLLCALL eviction in the orphaned range wrote, mirror of
            // repairRollcallEvictions (xchain-indexer/src/db/rollback/purge.js). Runs UNCONDITIONALLY:
            // an eviction over all-zero stakes mints no actions row, so firstActionIndex can be null.
            // It must precede the rollcall_absences delete below, which removes its only join key.
            if(this.activationDelay == null){
                logger.warn('ClientRollback: rollcall eviction delegation repair skipped (no coin supplied)');
            } else {
                try {
                    await this.db.doQuery(
                        "UPDATE delegations d " +
                        "JOIN rollcall_absences ra ON ra.source_id = d.source_id " +
                        "SET d.deactivation_block = NULL " +
                        "WHERE ra.evicted = 1 " +
                        "  AND ra.close_block >= ? " +
                        "  AND d.deactivation_block IS NOT NULL " +
                        "  AND d.deactivation_block = ra.close_block + ?",
                        [block_index, this.activationDelay]
                    );
                } catch(e){
                    // Skip only a schema gap (a replica predating the ROLLCALL tables holds no eviction).
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // The three BTC-side ROLLCALL tables key their block scope on close_block,
            // not block_index, so like price_snapshots they fall outside the generic
            // blockTables loop and need their own delete mirroring the source indexer's.
            //
            // This is NOT optional tidying. The generic loop swallows errno 1054, so had
            // these stayed in it the replica would have skipped them silently on every
            // reorg and kept serving epoch verdicts and absences for orphaned blocks --
            // a replica diverging from its source with nothing reporting it.
            // Each table has its own schema-gap guard: rollcall_gates ships in a later
            // migration than the other two, so its absence must not skip their unwind.
            for(const table of ['rollcall_gates', 'rollcall_absences', 'rollcalls']){
                try {
                    await this.db.doQuery("DELETE FROM " + table + " WHERE close_block >= ?", [block_index]);
                } catch(e){
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // oracle_prices is the per-action local mirror of PRICE v1 rows
            // (populated by hub_db_sync). Like price_snapshots, its rows are
            // tagged by source_chain + action_index and are NOT regenerated by a
            // from-genesis replay on the new chain. Deleting them here closes the
            // staleness window before hub-driven convergence catches up. The delete
            // MUST be qualified by source_chain (this.coin) because oracle_prices
            // holds rows from ALL chains and action_index is only unique within a
            // chain.
            if(firstActionIndex !== null){
                try {
                    await this.db.doQuery(
                        "DELETE FROM oracle_prices WHERE source_chain = ? AND action_index >= ?",
                        [this.coin, firstActionIndex]
                    );
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }
            }

            // cross_chain_calls / cross_chain_matches are the per-action local mirrors
            // of hub-relayed XCALL + cross-chain DEX rows (populated by hub_db_sync).
            // Like oracle_prices above, they are tagged by source chain + a per-chain
            // action_index and are NOT regenerated by a from-genesis replay, so deleting
            // the orphaned range here closes the staleness window before hub-driven
            // convergence (row:deleted) catches up. cross_chain_matches is two-sided: a
            // match drops when EITHER leg on this chain was rolled back. Predicates are
            // byte-identical to xchain-indexer/src/db/rollback/sweeps.js (drift-guarded by the markers).
            if(firstActionIndex !== null){
                let crossChainFrom = firstActionIndex;
                //<CROSS-CHAIN-MIRROR-REORG-DELETE>
                try {
                    await this.db.doQuery(
                        `DELETE FROM cross_chain_calls WHERE source_chain = ? AND source_action_index >= ?`,
                        [this.coin, crossChainFrom]);
                    await this.db.doQuery(
                        `DELETE FROM cross_chain_matches WHERE (a_chain = ? AND a_action_index >= ?) OR (b_chain = ? AND b_action_index >= ?)`,
                        [this.coin, crossChainFrom, this.coin, crossChainFrom]);
                    // bridge_transfers is the same kind of mirror and closes the same window. It is
                    // ONE-SIDED: the single source leg (the XBRIDGE v0 lock or v1 burn named by
                    // src_chain/src_action_index) is what a reorg takes away, so one column pair
                    // names the range. Kept LAST inside this try: a replica predating the bridge
                    // tables raises errno 1146 here, and the skip must not cost the two deletes
                    // above it. Byte-identical to xchain-indexer/src/db/rollback/sweeps.js (marker-guarded).
                    await this.db.doQuery(
                        `DELETE FROM bridge_transfers WHERE src_chain = ? AND src_action_index >= ?`,
                        [this.coin, crossChainFrom]);
                } catch(e){
                    // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                    // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                    if(!isSchemaGapError(e)) throw e;
                }
                //</CROSS-CHAIN-MIRROR-REORG-DELETE>
            }

            try {
                await this.db.doQuery("DELETE FROM sync_meta WHERE block_index >= ?", [block_index]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // Mirror the server's TransparencyLog.pruneFrom, which deletes BOTH
            // sync_meta AND merkle_epochs on reorg; the follower only mirrored
            // sync_meta above. merkle_epochs is sync-owned and reaches followers whole
            // in full snapshots and in every indexer incremental catch-up. Re-delivery
            // upserts a root on its unique epoch while preserving a replica-local id,
            // but an upsert cannot remove an epoch the source deleted. Delete every
            // orphaned-range epoch before the next catch-up. Keyed by end_block (not
            // block_index), like the server's prune. Falls outside blockTables.
            try {
                await this.db.doQuery("DELETE FROM merkle_epochs WHERE end_block >= ?", [block_index]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // attest_validator_stats: running per-validator aggregate counters
            // (fulfilled/missed/slashed). This table is NOT block-streamed to
            // replicas; it arrives whole in full snapshots and in every indexer
            // incremental catch-up (indexerFullDumpSet), and the thin
            // replica DB has none of the capability/governance machinery the source
            // uses to derive missed_count (the responsible-set capability snapshot),
            // so it cannot recompute these rows; reproducing that math here would
            // re-introduce the indexer-mirror drift the rollback guard exists to
            // catch. On reorg we therefore drop the rows whose most-recent touch is
            // in the orphaned range, so the replica never serves overcounted values
            // and let the next incremental catch-up or full snapshot restore correct counts
            // from the (now reorg-safe) source. Contrast markets: its VALUES converge
            // via the full-dump UPSERT (ON DUPLICATE KEY UPDATE) on the next snapshot,
            // so only its two source ROW deletes need mirroring here (above).
            // NOTE: between this DELETE and the next indexer incremental catch-up,
            // the replica serves no attest_validator_stats rows for the affected
            // validators; a follower that stops catching up keeps the gap. Acceptable
            // trade-off: correctness is preferred over availability for this table.
            // PHASE-4 GATE: this drop is safe only while quality_score/slashed_count
            // are display aggregates with no consensus reader. Before Phase-4 lets
            // quality_score drive live responsible-set selection or slashing, replace
            // this DELETE with a stale-pending-snapshot marking (a source-schema flag
            // carried by the snapshot ride-along), so a reorg cannot make a replica
            // serve a dropped row as a real zero score.
            try {
                await this.db.doQuery("DELETE FROM `attest_validator_stats` WHERE last_updated_block >= ?", [block_index]);
            } catch(e){
                // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                if(!isSchemaGapError(e)) throw e;
            }

            // Recalculate balances from the surviving credits/debits.
            // SQL is shared with ClientApplier via balance-helpers to prevent divergence.
            try {
                await balanceHelpers.rebuildBalances(this.db);
            } catch(e){
                // Only errno 1146 (missing table on an older-schema replica) is a
                // benign skip; log the step context and rethrow every real fault so
                // the outer catch aborts rather than committing a partial reorg-reset.
                if(e.errno !== 1146){ logger.error(util.format('rebuildBalances after rollback failed:', e)); throw e; }
            }

            // Refold the tokens metadata of every tick the orphaned range touched through
            // the source rollback's ticker-bearing tables. The source performs the same
            // full ISSUE-history refold when only a MINT, SEND or ledger row was orphaned,
            // keeping the affected set identical before the supply recompute.
            // Runs after every delete, as the source's refresh does, and BEFORE the supply
            // recompute below, which reads tokens.decimals.
            try {
                const refold = await tokenRefold.refoldTokenRows(this.db, refoldTickIds,
                    { network: this.network, coin: this.coin, blockIndex: block_index - 1 });
                if(refold.skipped.length)
                    logger.warn('ClientRollback: tokens refold skipped ' + refold.skipped.length + ' tick(s) whose first ' +
                        'issuance is not held locally (truncated replica?); their supply keeps the source value until ' +
                        'a forward window touches the tick; tick_ids ' + refold.skipped.slice(0, 20).join(','));
            } catch(e){
                if(!isSchemaGapError(e)){ logger.error(util.format('refoldTokenRows after rollback failed:', e)); throw e; }
            }

            // Recompute tokens.supply from the surviving credits/debits/escrows. The
            // orphaned MINT's credit row is deleted above, but tokens.supply was mutated
            // IN PLACE (no new row), so it survives the block-scoped deletes with the
            // inflated value; the source indexer's rollback recomputes it (updateTokens),
            // so without this the replica serves an over-inflated supply until the next
            // full snapshot. A truncated replica scopes this to tokens whose first
            // issuance is held, because a pre-floor token has only a partial ledger.
            // Mirrors xchain-indexer getTokenSupply (see balance-helpers).
            try {
                if(truncatedReplica)
                    await balanceHelpers.recomputeTokenSupplies(this.db,
                        { minTokenActionIndex: escrowFloorActionIndex });
                else
                    await balanceHelpers.recomputeTokenSupplies(this.db);
            } catch(e){
                // errno 1146 (missing table) is the only benign schema gap; log the
                // step and rethrow real faults so the outer catch rolls back.
                if(e.errno !== 1146){ logger.error(util.format('recomputeTokenSupplies after rollback failed:', e)); throw e; }
            }

            if(statsEnabled)
                await stats.applyRollback(this.db, collectedStats, block_index - 1, statsCtx);

            if((await this.db.commitTransaction()) === false)
                throw new Error('indexer rollback to block ' + block_index + ': no open transaction at commit; nothing was committed');
            logger.info('Indexer rollback to block ' + block_index + ' completed (' + this.util.getTimer(timer) + ')');

        } catch(e){
            await rollbackPreservingError(this.db, e, 'Indexer rollback');
            logger.error(util.format('Indexer rollback failed:', e));
            throw e;
        }
    }

    // Decoder rollback. Decoder schema has no actions / contract_emissions /
    // balances / sync_meta. Tx-scoped tables (transaction_outputs) must be
    // deleted BEFORE the parent transactions rows that gave them their
    // tx_index scope. events is left untouched: it has no block_index and no
    // monotonic cursor, so per-block rollback isn't possible without a schema
    // change (decoder review Finding D).
    async rollbackDecoder(block_index){
        let timer = this.util.startTimer();
        logger.info('Starting decoder rollback to block ' + block_index + '...');

        await this.db.beginTransaction();
        try {
            // Collect tx_indexes for the blocks being rolled back so we can
            // clean tx-scoped tables before the transactions row goes away.
            let txRows = await this.db.doQuery(
                "SELECT tx_index FROM transactions WHERE block_index >= ?",
                [block_index]
            );
            let txIndexes = txRows.map(r => Number(r.tx_index));

            if(txIndexes.length > 0){
                let placeholders = txIndexes.map(() => '?').join(',');
                for(let t of this.decoderTxScopedTables){
                    try {
                        await this.db.doQuery("DELETE FROM `" + t + "` WHERE tx_index IN (" + placeholders + ")", txIndexes);
                    } catch(e){
                        // Schema-gap errors (missing table/column on older replicas) are safe to skip.
                        // All other errors (deadlock, lock-wait, connection drop) must abort the reorg-reset.
                        if(!isSchemaGapError(e)) throw e;
                    }
                }
            }

            // Block-scoped: transactions before blocks (no declared FK in
            // current schema, but kept in dependency order for clarity).
            for(let t of this.decoderBlockTables){
                await this.db.doQuery("DELETE FROM `" + t + "` WHERE block_index >= ?", [block_index]);
            }

            // index_addresses, index_transactions, pubkeys: append-only;
            // orphan rows are harmless (the sync stream uses INSERT IGNORE to
            // re-introduce them when new blocks arrive). Skip.
            //
            // "Harmless" holds because these surrogate ids are local-only and feed no
            // consensus value; block hashes are computed from resolved strings, not lookup
            // ids (the current BLOCK_HASH_VERSION). Never let a lookup id back into a hashed projection.

            if((await this.db.commitTransaction()) === false)
                throw new Error('decoder rollback to block ' + block_index + ': no open transaction at commit; nothing was committed');
            logger.info('Decoder rollback to block ' + block_index + ' completed (' + this.util.getTimer(timer) + ')');

        } catch(e){
            await rollbackPreservingError(this.db, e, 'Decoder rollback');
            logger.error(util.format('Decoder rollback failed:', e));
            throw e;
        }
    }
}

// Re-derive tokens.escrow_action_index (the ownership-escrow gate) from the
// already-replicated offer/status tables. Shared by ClientRollback (reorg path,
// after orphaned offers/statuses are deleted) and ClientApplier (forward-apply
// path, after the block's offers/statuses are inserted) so both derive
// byte-identical gate values. The SQL between the //<ESCROW-REDERIVE-SQL> markers
// is kept logically identical with xchain-indexer/src/db/rollback/rederive.js (cross-repo
// drift guard in test/unit/rollback_coverage.test.js). Uses db.doQuery so it joins
// whatever transaction the caller already opened.
// Affected set = currently-escrowed tokens (Class A) UNION tokens with a
// surviving still-escrowed GIVE_OWNERSHIP offer (Class B).
function actionIndexBelowFloor(actionIndex, floorActionIndex){
    if(actionIndex === null || actionIndex === undefined ||
       floorActionIndex === null || floorActionIndex === undefined) return false;
    try {
        return BigInt(actionIndex) < BigInt(floorActionIndex);
    } catch(e){
        let action = Number(actionIndex), floor = Number(floorActionIndex);
        return Number.isFinite(action) && Number.isFinite(floor) && action < floor;
    }
}

async function rederiveEscrowGate(db, { floorActionIndex } = {}){
    //<ESCROW-REDERIVE-SQL>
    const escrowAffectedTickersSql =
        `SELECT DISTINCT tk.tick FROM tokens t INNER JOIN index_tickers tk ON tk.id=t.tick_id WHERE t.escrow_action_index IS NOT NULL
         UNION
         SELECT DISTINCT tk.tick FROM index_tickers tk WHERE tk.id IN (
             SELECT o.give_tick_id FROM orders o INNER JOIN order_statuses st ON st.order_action_index=o.action_index INNER JOIN index_statuses si ON si.id=st.status_id WHERE o.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM order_statuses x WHERE x.order_action_index=o.action_index) AND si.status IN ('open','cancelling','expiring')
             UNION ALL
             SELECT s.give_tick_id FROM swaps s INNER JOIN swap_statuses st ON st.swap_action_index=s.action_index INNER JOIN index_statuses si ON si.id=st.status_id WHERE s.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM swap_statuses x WHERE x.swap_action_index=s.action_index) AND si.status IN ('open','cancelling','expiring')
             UNION ALL
             SELECT d.give_tick_id FROM dispensers d INNER JOIN dispenser_statuses st ON st.dispenser_action_index=d.action_index INNER JOIN index_statuses si ON si.id=st.status_id WHERE d.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM dispenser_statuses x WHERE x.dispenser_action_index=d.action_index) AND si.status IN ('open','cancelling')
         )`;
    const escrowOpenOfferSql =
        `SELECT o.action_index FROM orders o INNER JOIN order_statuses st ON st.order_action_index=o.action_index INNER JOIN index_statuses si ON si.id=st.status_id INNER JOIN index_tickers tk ON tk.id=o.give_tick_id WHERE tk.tick=? AND o.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM order_statuses x WHERE x.order_action_index=o.action_index) AND si.status IN ('open','cancelling','expiring')
         UNION ALL
         SELECT s.action_index FROM swaps s INNER JOIN swap_statuses st ON st.swap_action_index=s.action_index INNER JOIN index_statuses si ON si.id=st.status_id INNER JOIN index_tickers tk ON tk.id=s.give_tick_id WHERE tk.tick=? AND s.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM swap_statuses x WHERE x.swap_action_index=s.action_index) AND si.status IN ('open','cancelling','expiring')
         UNION ALL
         SELECT d.action_index FROM dispensers d INNER JOIN dispenser_statuses st ON st.dispenser_action_index=d.action_index INNER JOIN index_statuses si ON si.id=st.status_id INNER JOIN index_tickers tk ON tk.id=d.give_tick_id WHERE tk.tick=? AND d.give_ownership=1 AND st.action_index=(SELECT MAX(x.action_index) FROM dispenser_statuses x WHERE x.dispenser_action_index=d.action_index) AND si.status IN ('open','cancelling')
         ORDER BY action_index ASC
         LIMIT 1`;
    //</ESCROW-REDERIVE-SQL>
    const currentEscrowSql =
        `SELECT t.escrow_action_index FROM tokens t INNER JOIN index_tickers tk ON tk.id=t.tick_id
         WHERE tk.tick=? LIMIT 1`;
    const latestEscrowStatusSql =
        `SELECT status FROM (
             SELECT st.action_index, si.status FROM order_statuses st INNER JOIN index_statuses si ON si.id=st.status_id WHERE st.order_action_index=?
             UNION ALL
             SELECT st.action_index, si.status FROM swap_statuses st INNER JOIN index_statuses si ON si.id=st.status_id WHERE st.swap_action_index=?
             UNION ALL
             SELECT st.action_index, si.status FROM dispenser_statuses st INNER JOIN index_statuses si ON si.id=st.status_id WHERE st.dispenser_action_index=?
         ) escrow_statuses ORDER BY action_index DESC LIMIT 1`;
    const openStatuses = new Set(['open', 'cancelling', 'expiring']);
    let escrowTickers = await db.doQuery(escrowAffectedTickersSql, []);
    for(let row of escrowTickers){
        if(floorActionIndex !== null && floorActionIndex !== undefined){
            let tokenRows = await db.doQuery(currentEscrowSql, [row.tick]);
            let currentEscrow = tokenRows.length ? tokenRows[0].escrow_action_index : null;
            if(actionIndexBelowFloor(currentEscrow, floorActionIndex)){
                let statusRows = await db.doQuery(latestEscrowStatusSql,
                    [currentEscrow, currentEscrow, currentEscrow]);
                let locallyClosed = statusRows.length > 0 && !openStatuses.has(statusRows[0].status);
                if(!locallyClosed) continue;
            }
        }
        let offerRows = await db.doQuery(escrowOpenOfferSql, [row.tick, row.tick, row.tick]);
        let newEscrow = (offerRows.length > 0) ? offerRows[0].action_index : null;
        await db.doQuery("UPDATE tokens SET escrow_action_index=? WHERE tick_id=(SELECT id FROM index_tickers WHERE tick=? LIMIT 1)", [newEscrow, row.tick]);
    }
}

// Re-derive order_matches.status for COINPay matches from the already-replicated
// coinpay_statuses rows. Replica mirror of the re-derive in
// xchain-indexer/src/rollback/rederive.js: a COINPay match is written `pending_coinpay` and
// promoted IN PLACE to `valid` by the settling COINPAY, which is a LATER action, so the
// reorg delete removes the payment and leaves the promotion standing on a surviving
// match row. Without this the replica keeps a `valid` match a from-genesis replay reads
// as `pending_coinpay`.
//
// Settlement proof is a `fulfilled` coinpay_statuses row for the obligation, whose
// coinpay_action_index IS the match's action_index. Both statements touch only rows whose
// status disagrees and no-op when the target status has never been minted locally, so
// neither can blank a status_id. The SQL between the //<COINPAY-MATCH-REDERIVE-SQL>
// markers is kept logically identical with xchain-indexer/src/db/rollback/rederive.js
// (cross-repo drift guard in test/unit/rollback_coverage.test.js). Uses db.doQuery so it joins
// whatever transaction the caller already opened.
//
// Skipped on a truncated replica: it holds only [base..tip] of coinpay_statuses, so
// "no fulfilled status" there cannot be told from "the payment predates my floor", and
// demoting on that reading would invent a divergence rather than remove one.
async function rederiveCoinpayMatchStatus(db){
    //<COINPAY-MATCH-REDERIVE-SQL>
    const coinpayMatchDemoteSql =
        `UPDATE order_matches SET status_id=(SELECT id FROM index_statuses WHERE status='pending_coinpay' LIMIT 1)
         WHERE settlement_type='coinpay'
           AND (SELECT id FROM index_statuses WHERE status='pending_coinpay' LIMIT 1) IS NOT NULL
           AND status_id=(SELECT id FROM index_statuses WHERE status='valid' LIMIT 1)
           AND action_index NOT IN (SELECT cs.coinpay_action_index FROM coinpay_statuses cs INNER JOIN index_statuses si ON si.id=cs.status_id WHERE si.status='fulfilled' AND cs.coinpay_action_index IS NOT NULL)`;
    const coinpayMatchPromoteSql =
        `UPDATE order_matches SET status_id=(SELECT id FROM index_statuses WHERE status='valid' LIMIT 1)
         WHERE settlement_type='coinpay'
           AND (SELECT id FROM index_statuses WHERE status='valid' LIMIT 1) IS NOT NULL
           AND status_id=(SELECT id FROM index_statuses WHERE status='pending_coinpay' LIMIT 1)
           AND action_index IN (SELECT cs.coinpay_action_index FROM coinpay_statuses cs INNER JOIN index_statuses si ON si.id=cs.status_id WHERE si.status='fulfilled' AND cs.coinpay_action_index IS NOT NULL)`;
    //</COINPAY-MATCH-REDERIVE-SQL>
    await db.doQuery(coinpayMatchDemoteSql, []);
    await db.doQuery(coinpayMatchPromoteSql, []);
}

// Re-derive tokens.bridged from the already-replicated xbridges rows. Replica mirror of
// xchain-indexer/src/db/rollback/rederive.js rederiveTokenBridged: the bit is a write-time
// cache of "this token has an applied XBRIDGE v3 lock", so after the reorg delete it is
// cleared on every token with no surviving valid v3 lock. It only ever clears, because a
// surviving lock already set the bit. The SQL between the //<TOKEN-BRIDGED-REDERIVE-SQL>
// markers is kept logically identical with the source's (cross-repo drift guard in
// test/unit/rollback_coverage.test.js). Uses db.doQuery so it joins whatever transaction
// the caller already opened. Skipped on a truncated replica (see the call site).
async function rederiveTokenBridged(db){
    //<TOKEN-BRIDGED-REDERIVE-SQL>
    const tokenBridgedClearSql =
        `UPDATE tokens SET bridged=0
         WHERE bridged=1 AND NOT EXISTS (
             SELECT 1 FROM xbridges x INNER JOIN index_statuses s ON (s.id=x.status_id)
             WHERE x.tick_id=tokens.tick_id AND x.version=3 AND s.status='valid')`;
    //</TOKEN-BRIDGED-REDERIVE-SQL>
    await db.doQuery(tokenBridgedClearSql, []);
}

// Hung on the class rather than on module.exports so the file has ONE export
// shape. Every call site reads the same property off the same object either way.
ClientRollback.rederiveEscrowGate = rederiveEscrowGate;
ClientRollback.rederiveCoinpayMatchStatus = rederiveCoinpayMatchStatus;
ClientRollback.rederiveTokenBridged = rederiveTokenBridged;
ClientRollback.purgeOrphanedPriceSnapshots = purgeOrphanedPriceSnapshots;
ClientRollback.PRICE_SNAPSHOT_PURGE_CHUNK = PRICE_SNAPSHOT_PURGE_CHUNK;
ClientRollback.PRICE_SNAPSHOT_PURGE_TIMEOUT_RETRIES = PRICE_SNAPSHOT_PURGE_TIMEOUT_RETRIES;

module.exports = ClientRollback;
