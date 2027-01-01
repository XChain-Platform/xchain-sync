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
 * XChain Sync - Replicated Table Topology
 *
 * Single source of truth for the set of tables that replicate per block from a
 * source node to its followers, keyed by dbType. Two consumers read this:
 *
 *   - ServerPoller reads rows from these tables (scoped by block/tx/action
 *     index) to build the live block payloads it broadcasts.
 *   - The status/verification path counts rows in the same set to detect
 *     replica incompleteness (see api.buildStatusRow and
 *     ClientSync.verifyAgainstSource).
 *
 * Keeping both consumers on one definition means the row-count completeness
 * check can never silently drift from the set of tables that are actually
 * streamed: a table added to live sync automatically joins the check, and a
 * table removed from it automatically leaves.
 *
 * Decoder coverage is 8 of 11 schema tables, not every table:
 * mempool_transactions, dispenser_extension_undo and block_tx_index_end stay
 * local. Scope note:
 * this is deliberately the *per-block streamed* set. Tables that
 * converge through other channels (a full/incremental snapshot ride-along, or
 * no xchain-sync channel at all) are intentionally excluded, because their
 * counts legitimately diverge between nodes and comparing them would raise
 * false incompleteness alarms instead of catching real ones:
 *   - attest_validator_stats          running aggregate, never per-block; full-dumped in full
 *                                     and every incremental snapshot (indexerFullDumpSet)
 *   - markets                         derived OHLCV, never per-block; full-dumped in full
 *                                     and every incremental snapshot (indexerFullDumpSet)
 *   - mempool_transactions            non-deterministic across nodes
 *   - dispensers (decoder)            mutated in place by decoder writes that ride no per-block
 *                                     stream: the soft-expire UPDATE of expired_block_index
 *                                     (deleteOpenDispensers), the format-2 edit's expiration
 *                                     extend with same-block un-expire
 *                                     (extendOpenDispenserExpirationBySource), the reorg
 *                                     rewind of expiration and expired_block_index through
 *                                     dispenser_extension_undo (restoreDispenserExtensions),
 *                                     the reorg un-expire UPDATE and reorg DELETE by tx_index
 *                                     (deleteBlockRows), and the deferred hard purge
 *                                     (purgeExpiredDispensers). The extend and the reorg
 *                                     rewind leave no block marker on the row, so any channel
 *                                     replacing the full-table reconcile must carry every
 *                                     write in this list. It IS in the
 *                                     decoder `special` bucket so it joins the /status
 *                                     completeness count, but that count is a post-replace
 *                                     equality sanity check, never a drift detector: a
 *                                     soft-expire leaves the counts equal and a hard-purge
 *                                     leaves the replica AHEAD, which verifyTableCounts does
 *                                     not report for a decoder: it reports replica-ahead only
 *                                     for indexer exact-parity tables at equal height, and the
 *                                     decoder dispensers table must stay out of any decoder
 *                                     exact-parity set while the reconcile holds it. Parity rests
 *                                     entirely on the apply-side reconcile,
 *                                     ClientApplier.applyDispensersReplace via
 *                                     ClientSync.reconcileDispensers, whose cadence is set
 *                                     by DISPENSERS_RECONCILE_EVERY and
 *                                     DISPENSERS_RECONCILE_MAX_INTERVAL_MS. Every reorg
 *                                     also arms an immediate attempt, and a failed attempt
 *                                     retries after DISPENSERS_RECONCILE_REORG_RETRY_MS.
 *   - dispenser_extension_undo       decoder-local reorg journal: the pre-image of each row a
 *                                     format-2 expiration extend touched, written and consumed
 *                                     on the decoder's own block transaction (restored by
 *                                     restoreDispenserExtensions then deleted by block on
 *                                     reorg, pruned below the safe height).
 *                                     The replica rolls dispensers back through the full-table
 *                                     reconcile, never through this journal, so it is neither
 *                                     streamed, counted nor content-checked, and it must stay
 *                                     out of every channel like mempool_transactions.
 *   - block_tx_index_end             decoder-local parse cursor: the tx_index the decoder's
 *                                     parse loop held at the end of each stored block, so a
 *                                     restart resumes numbering past a trailing skipped
 *                                     carrier. Written in the decoder's own block transaction
 *                                     and deleted with the block on reorg. A replica assigns
 *                                     no tx_index, so it is neither streamed, counted nor
 *                                     content-checked, and stays out of every channel.
 *   - cross_chain_calls,              hub-mirrored via hub_db_sync, not produced by block
 *     cross_chain_matches,            processing, and pushed or retracted by the hub out
 *     oracle_prices,                  of band with block apply (its price and dex reorg
 *     capability_snapshots,           pushes), so they cannot ride the per-block stream.
 *     state_checkpoints,              xchain-sync NEVER replicates them on any channel: the
 *     price_snapshots,                per-block stream, the incremental catch-up and the
 *     anchor_reward_attestations,     full and incremental snapshots all exclude them, the
 *     attestation_responses,          last through SnapshotBuilder.OPERATOR_LOCAL_TABLES. On
 *     bridge_transfers,               a source node they converge through hub_db_sync. A
 *     policy_snapshots,
 *     list_snapshots,
 *     remote_token_snapshots          serving node does not fall back to a local mirror
 *                                     either: the explorer reads the consensus-relevant ones
 *                                     from the MANDATORY co-located hub DB and fails loud
 *                                     without it (its checkpoint and match sources throw,
 *                                     and it asserts the hub DB at startup) rather than
 *                                     serving stale local rows. The set is every
 *                                     table_lifecycle.js entry with replication 'hub-mirror';
 *                                     that registry is the authority and this column is a
 *                                     reading aid.
 *   - icons                           replication 'local': never leaves the node, on any
 *                                     channel. The per-block stream, the incremental
 *                                     catch-up and both snapshot kinds exclude it through
 *                                     SnapshotBuilder.OPERATOR_LOCAL_TABLES, so it is not a
 *                                     snapshot ride-along either.
 *
 ********************************************************************/

const lifecycle = require('../table_lifecycle');
const { generatedColumns } = require('./generated_columns');

// These hub-mirror tables never ride a sync payload, but a follower can run its
// own hub_db_sync subscription and therefore needs their source DDL admitted by
// schema healing. Keep the exception narrow: adding every hub-mirror table here
// would silently change the established channel boundary.
const ANCHOR_ROOT_SCHEMA_TABLES = Object.freeze([
    'anchor_root_batches',
    'anchor_root_rows'
]);

// Per-block replicated table topology by dbType. ServerPoller consumes the
// structured form (it needs the per-scope split for its index joins); the
// verification path consumes the flattened union via getReplicatedTables().
//
// The INDEXER topology is generated from the table-lifecycle registry
// (src/table_lifecycle.js, byte-identical twin of the xchain-indexer copy):
// each indexer table's registry entry declares its stream scope, so adding a
// table there simultaneously adds it to the per-block stream, the /status
// completeness count, and both rollback sets. The DECODER topology stays
// declared literally below: that schema is owned by xchain-decoder and has
// its own, much smaller lifecycle (see the scope notes above).
const TOPOLOGY = {

    // Decoder schema: a much smaller surface area than indexer, and the one
    // topology still declared by hand. test/unit/decoder_table_classification.test.js
    // enumerates xchain-decoder/src/sql and fails on any table classified neither
    // here nor in its DECODER_EXCLUDED set, so the count is proven, not counted.
    // mempool_transactions is intentionally excluded, being non-deterministic
    // across nodes.
    decoder: {
        // Block-scoped tables (key off block_index directly)
        blockScoped:  ['blocks', 'transactions'],
        // Tx-scoped tables (key off tx_index -> transactions.block_index).
        // dispensers is deliberately NOT per-block-streamed: per-block replication
        // captures only rows *inserted* in a block (via the tx_index->block_index
        // join), but the decoder also mutates dispensers in place and deletes them
        // (the full list of writes is in the header's dispensers entry).
        // None of them rides the block stream, so streaming inserts alone would
        // let a follower's dispensers count drift away from the source. dispensers
        // is instead listed in `special` below, where it converges through the
        // periodic full-table reconcile; the count it joins there cannot detect
        // that UPDATE/DELETE drift (see the note on that bucket).
        txScoped:     ['transaction_outputs'],
        // Decoder doesn't have action-scoped tables
        actionScoped: [],
        // Append-only lookup tables that may grow as new blocks are processed.
        // events is operational/logging; included so consumers see decoder activity.
        index:        ['index_addresses', 'index_transactions', 'pubkeys', 'events'],
        // Replicated-for-completeness-counting but NOT extracted by ServerPoller's
        // per-scope loops (ServerPoller reads only blockScoped/txScoped/actionScoped/
        // index). dispensers lives here so it enters the /status row-count
        // completeness check (getReplicatedTables) without being streamed per block:
        // it converges via full snapshot + the periodic re-dump/replace reconcile,
        // which is the ONLY thing keeping it in parity (the header's dispensers entry
        // lists the writes that reconcile must capture). The count is a post-replace
        // equality sanity check, not a backstop: the hard-purge DELETE gap leaves
        // the replica ahead (ClientSync.verifyTableCounts reports replica-ahead only for
        // indexer exact-parity tables at equal height, never for a decoder)
        // and a soft-expire UPDATE leaves counts equal, so neither can ever fire, and
        // ClientSync.incrementalCatchUp excludes the table on every non-reconcile cycle.
        special:      ['dispensers']
    },

    // Indexer schema: generated from the table-lifecycle registry. Notable
    // structural facts live with the registry entries rather than in comments
    // here; the two that trip people up: balances/events have no
    // action_index column (the per-block action join would throw), and
    // sync_meta rides the `special` bucket because TransparencyLog.recordBlock
    // writes the source row AFTER buildBlockPayload runs, so a blockScoped
    // read would always see the current block's row missing.
    indexer: lifecycle.streamTopology()
};

// Return the structured topology (per-scope table lists) for a dbType.
// Unknown / undefined dbTypes fall back to 'indexer' (the default db.dbType).
function getTopology(dbType){
    return TOPOLOGY[dbType === 'decoder' ? 'decoder' : 'indexer'];
}

// Flattened, de-duplicated union of every per-block replicated table for a
// dbType. This is the set whose row counts must agree between a source and a
// complete follower, published by the /status endpoint and compared by the
// client verifier.
function getReplicatedTables(dbType){
    let t = getTopology(dbType);
    // `special` carries replicated-but-not-per-scope-extracted tables (indexer
    // sync_meta, decoder dispensers) so they join the completeness count check
    // without being read by ServerPoller's per-scope loops. Guarded with `|| []`
    // for forward-compat with older topologies.
    let all = [].concat(t.blockScoped, t.txScoped, t.actionScoped, t.index, t.special || []);
    return [...new Set(all)];
}

// Permit remote schema healing only for tables that replicate through a sync
// channel. The lifecycle registry supplies snapshot-only indexer tables, while
// the topology remains the authority for streamed indexer and decoder tables.
function getSchemaHealingTables(dbType){
    const type = dbType === 'decoder' ? 'decoder' : 'indexer';
    const tables = new Set(getReplicatedTables(type));
    if(type === 'indexer'){
        for(const table of lifecycle.tablesWhere(row => row.replication === 'snapshot')) tables.add(table);
        for(const table of ANCHOR_ROOT_SCHEMA_TABLES) tables.add(table);
    }
    return [...tables];
}

// Keep the sparse journals that repair infra roots on forward apply or rollback.
// This sync-only list avoids adding replication policy to the byte-twinned indexer
// lifecycle registry, while making the repair dependency explicit at the filter.
const INFRA_REPAIR_TABLES = Object.freeze([
    'unstakes',
    'capability_slash_debits',
    'anchor_reward_reconcile_log',
    'rollcall_absences'
]);

// Include registry-marked roots, every streamed lookup, actions, the repair journals
// above, and the durable tip markers in infra-only forwarding. The repair journals close
// the apply/rollback join surface. blocks and sync_meta keep restart resume and the
// duplicate guard on the same live height as the rows already applied.
function getInfraTables(dbType){
    if(dbType === 'decoder') return new Set();
    const roots = lifecycle.tablesWhere((row) => row.infra === true);
    return new Set([...roots, ...getTopology('indexer').index, 'actions',
        ...INFRA_REPAIR_TABLES, 'blocks', 'sync_meta']);
}

// Stream tables a replica may replace whole from the source once a row-count gap
// persists: the registry's replicaRepair marks, plus mappings_files. A copy that ran
// before the source sent a file's rows with its link lacks them for good, and the
// stream never returns to those blocks. Kept on this side so the byte-twinned
// registry stays as the indexer ships it; the client and the repair route both read it.
const REPLACE_REPAIR_TABLES = Object.freeze([...new Set([
    ...lifecycle.tablesWhere(t => t.replication === 'stream:action' && t.replicaRepair === 'replace'),
    'mappings_files'
])]);

// Replicated tables whose content cannot converge between source and replica, so
// neither the /status row-count check (ClientSync.verifyTableCounts) nor the
// content-parity plan may compare them. Both read this one declaration.
//
// `events` is an append-only operational log keyed by an AUTO_INCREMENT id both
// sides generate independently, applied with INSERT IGNORE, so a source row whose
// id the replica already used is dropped and the replica keeps its own row there.
// The id-windowed content digest then sees equal counts over different rows.
const OPERATIONAL_LOG_TABLES = Object.freeze(['events']);

// The advisory content-parity plan for a dbType: the replicated tables whose
// CONTENT (not merely their row count) a follower can prove against the source,
// each paired with the bound its checksum window uses.
//
// Coverage is the per-block replicated set minus the two exclusion classes the
// registry declares (src/table_lifecycle.js CONTENT_PARITY_*): the operator
// carve-outs (markets, decoder dispensers). The in-place mutated (state_hash)
// tables stay IN the plan; only their in-place edited columns leave the preimage,
// through excludedColumns (CONTENT_PARITY_IN_PLACE_COLUMNS), so their append-only
// columns are still window-checked. The operational logs above are out too, as the count check leaves
// them out. Derived from the same topology the stream and the row counts use, so
// a table added to replication joins this check with no second list to update.
//
// bound values, consumed by BlockHasher.computeTableContentChecksums:
//   'block'    the table carries block_index; window it directly
//   'action'   action-scoped; window through the actions join, exactly as
//              ServerPoller streams it (a.block_index, never a tx join)
//   'tx'       decoder tx-scoped; window through the transactions join
//   'emission' contract_emissions only: its action_index is NULL for internal
//              emissions, so it windows through the execution_index chain,
//              matching db.getEmissionRowsForBlock rather than the generic join
//   'id'      inert append-only lookup with no block column; windowed by a
//              source-published id ceiling instead of a block range
function contentParityPlan(dbType){
    let type = (dbType === 'decoder') ? 'decoder' : 'indexer';
    let t = getTopology(type);
    let plan = [];
    let add = (table, bound) => {
        if(lifecycle.contentParityCarveOut(table, type) !== null) return; // operator ruling
        if(OPERATIONAL_LOG_TABLES.includes(table)) return;               // ids diverge by construction
        if(plan.some(p => p.table === table)) return;                    // topology buckets can overlap
        let columns = lifecycle.contentParityExcludedColumns(table).concat([...generatedColumns(table)]);
        if(table === 'orders') columns.push('match_price_key'); // Source startup backfills old rows locally.
        const excludedColumns = [...new Set(columns)];
        plan.push({ table, bound, excludedColumns });
    };
    for(let table of (t.blockScoped || [])) add(table, 'block');
    for(let table of (t.txScoped    || [])) add(table, 'tx');
    for(let table of (t.actionScoped|| [])) add(table, table === 'contract_emissions' ? 'emission' : 'action');
    for(let table of (t.index       || [])) add(table, lifecycle.contentParityLookupBound(table, type));
    // `special` carries replicated-but-not-per-scope-extracted tables. sync_meta is
    // block-keyed (one row per block); the decoder's dispensers is carved out above.
    for(let table of (t.special     || [])) add(table, 'block');
    return plan;
}

// Every replicated table that is NOT in the content-parity plan, mapped to the
// reason it is out. Exists so the coverage guard can assert the complement is
// exactly the declared exclusions and nothing has silently fallen
// through: a replicated table that is neither checked nor knowingly excluded is
// the defect  was raised for.
function contentParityExclusions(dbType){
    let type = (dbType === 'decoder') ? 'decoder' : 'indexer';
    let out = {};
    for(let table of getReplicatedTables(type)){
        let carve = lifecycle.contentParityCarveOut(table, type);
        if(carve !== null) out[table] = 'operator-carve-out: ' + carve;
        else if(OPERATIONAL_LOG_TABLES.includes(table))
            out[table] = 'operational log: independently generated ids applied with INSERT IGNORE; neither count nor id-windowed content can converge';
    }
    return out;
}

// Per-block replicated tables that do NOT exist in a schema.
//
// `present` is the Set of local base-table names from db.listExistingTables().
// Every apply path tolerates MariaDB errno 1146 so an older replica schema
// cannot wedge on a table the source has gained; the cost of that tolerance is
// that a schema gap degrades to SILENT partial replication (halted:false,
// lag_blocks:0, whole tables never arriving). This is the one function that
// names the gap: any table in the per-block replicated set that this schema
// lacks is a table replication will skip without ever failing.
//
// Client callers pass the validated source table set so a mixed-version source
// does not make build-newer tables look like replica gaps. Server callers omit
// it and continue checking their own schema against this build's topology.
// Returns null when either required listing is unavailable: "unknown" must not
// read as "nothing missing".
function missingReplicatedTables(present, dbType, sourcePresent){
    if(!present || typeof present.has !== 'function') return null;
    if(sourcePresent === null || (sourcePresent !== undefined && typeof sourcePresent.has !== 'function')) return null;
    return getReplicatedTables(dbType)
        .filter(t => (sourcePresent === undefined || sourcePresent.has(t)) && !present.has(t))
        .sort();
}

// The cursor column for id-ordered paging of an append-only lookup table
// (SnapshotBuilder.streamTableRowsById / ClientSync.syncLookupTablesPaged).
//
// It is always the AUTO_INCREMENT `id`, and the decoder `pubkeys` table is why that
// is stated rather than assumed: its PRIMARY KEY is `address_id`, which is NOT
// monotonic with INSERT order, because a pubkeys row is inserted when its address
// first SPENDS while its address_id was assigned earlier, when the address was first
// SEEN. An address_id cursor therefore
// skips a fresh row that lands below the replica's high-water mark permanently, and
// the indexer's LEFT JOIN then resolves source_pubkey to NULL, which is a consensus
// divergence. pubkeys carries a surrogate AUTO_INCREMENT `id` for exactly this, used
// as a replication cursor only and never hashed. Every cursor column is monotonic and
// every such table is INSERT-only, so `<col> > cursor ORDER BY <col>` is stable. The
// decoder writes pubkeys only inside a confirmed block transaction; its mempool lane
// carries a discovered key until confirmation without allocating an id. Reorg cleanup
// deliberately retains known pubkeys, so an orphaned block can leave known residue.
function lookupCursorColumn(table){
    // eslint-disable-next-line no-unused-vars
    return 'id';
}

module.exports = {
    getTopology, getReplicatedTables, getSchemaHealingTables, getInfraTables,
    missingReplicatedTables, lookupCursorColumn,
    contentParityPlan, contentParityExclusions, OPERATIONAL_LOG_TABLES,
    ANCHOR_ROOT_SCHEMA_TABLES, REPLACE_REPAIR_TABLES
};
