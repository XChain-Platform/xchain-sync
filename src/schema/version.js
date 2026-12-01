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
 * XChain Sync - Snapshot Schema Version
 *
 * SCHEMA_VERSION carries an independent version per dbType ({ indexer, decoder }).
 * Bump only the key whose replicated DB had a DDL change that affects what rows a
 * follower can store (a column, primary key, foreign key, unique index or constraint
 * change) OR a wire-encoding change to its row values. A non-unique secondary-index-
 * only migration changes query performance rather than replicated columns or payload
 * shape, so it is recorded at MIGRATION_FRONTIER without a version bump. Keeping the
 * two versions separate means a schema change to one DB does not force the other
 * dbType's validators to restart; only validators of the changed dbType see a mismatch.
 * Mismatched versions cause those validators to refuse the snapshot and log a clear
 * error rather than silently corrupting replica state.
 * After bumping a key, that dbType's validators must be restarted (or will
 * restart automatically on the next bootstrap) so that fetchAndApplySchema
 * re-runs against the new schema.
 *
 * Version history:
 *   1 - initial replicated schema (both dbTypes).
 *   2 - binary (BLOB/binary) column values are base64-encoded on the wire
 *       as a { "__xbin__": "<base64>" } sentinel and decoded back to Buffers
 *       on apply (see src/util/wire_codec.js). Prior versions corrupted every
 *       binary column. A v1 peer fails closed against a v2 snapshot. This wire
 *       change affected both dbTypes, so both keys advanced to 2 together.
 *   3 - (indexer only) incremental snapshots and live block payloads gained an
 *       `updated_rows` channel carrying the current state of SURVIVING rows the source
 *       mutated in place (deactivation_block, SLASH amounts, v0 request_status), which
 *       the action_index-scoped paths cannot reach. The follower UPSERTs them and
 *       re-derives the escrow gate locally; a v2 follower silently ignores the field
 *       and stays divergent, so the bump forces a coordinated server+follower upgrade.
 *       Decoder is unaffected (none of these tables exist there) and stays at 2.
 *   4 - (indexer only) two DDL changes to `attests`, both on the action_index-scoped
 *       stream: the `request_status` ENUM widened with the terminal value 'rejected',
 *       and the `request_id_version` index relaxed from UNIQUE to non-unique so a
 *       request can carry one v1 row per retry round. A v3 follower keeps the narrow
 *       ENUM, so a streamed 'rejected' row either fails the block apply in strict mode
 *       or coerces to '' and flows through as serviceable; it also keeps the stale
 *       UNIQUE, so the second v1 row hits ER_DUP_ENTRY under ClientApplier's plain
 *       INSERT and stalls the queue. Both migrations are mode=auto, so they self-heal
 *       fleet-wide on the forced restart. Decoder is unaffected and stays at 3.
 *   3 - (decoder only) `dispensers.expiration` converted from DATETIME to
 *       BIGINT UNSIGNED holding raw unix seconds. The old DATETIME path silently
 *       NULLed any expiration past Y2038 while the protocol accepts values up to
 *       4294967295 (year 2106), so a v2 replica still on DATETIME disagrees with the
 *       source about which dispensers are expired. That migration is mode=manual and
 *       does NOT auto-apply on follower startup, so this bump is what makes the
 *       ordering enforced rather than advisory: a v2 follower must run it (or re-sync
 *       to the fresh BIGINT base schema) before it can consume v3. Indexer is
 *       unaffected by this key and stays at 4.
 *   5 - (indexer only) `block_index BIGINT NULL` added to the replicated lookup tables
 *       `index_addresses` and `index_tickers`, recording the block at which each dense
 *       index id was first assigned so a reorg can delete index rows created in
 *       orphaned blocks, which is what makes a wire ^<id> reference resolve to the same
 *       entity on every node. It enters no block-hash preimage (getBlockHashes resolves
 *       ids to canonical strings), so this is purely a replication-DDL concern.
 *       ClientApplier derives its INSERT column list from the SERVER row's keys, so a
 *       v4 follower that has not run the migration hits Unknown column 'block_index'
 *       and stalls its queue with a cryptic error; the bump replaces that with an
 *       explicit mismatch. The migration is mode=auto and the index_* tables resume via
 *       INSERT IGNORE paged from a MAX(id) cursor, so no full re-snapshot is needed.
 *       Decoder is unaffected (these tables do not exist there) and stays at 3.
 *   6 - (indexer only) BET parimutuel betting: four new replicated tables (bet_feeds,
 *       bets, bet_feed_statuses, bet_statuses; stream:action, base-schema files so
 *       fresh replicas create them from the schema fetch) plus two updated_rows classes
 *       for surviving bet_feeds rows latched or terminal-flipped in place
 *       (closed_block / terminal_block) and surviving bets rows settled in place
 *       (settled_block), with matching ClientRollback resets. A v5 follower would
 *       silently ignore both and serve permanently-open feeds after any latch, flip or
 *       settlement it missed. Decoder is unaffected and stays at 3.
 *   7 - (indexer only) BET cancel/resolve status rows: two more replicated tables,
 *       bet_cancels and bet_resolves (stream:action, base-schema files plus a dated
 *       migration). BET formats 1 and 3 previously owned no row of their own, so a
 *       chain-rejected cancel or resolve persisted no parse status and every API
 *       consumer had to assume it succeeded. They are pure reporting (no validation,
 *       settlement or hash path reads them) and add no updated_rows class, but a v6
 *       follower lacks the tables entirely and could not apply the streamed rows.
 *       Decoder is unaffected and stays at 3.
 *   8 - (indexer only) deferred chunked-DEPLOY assembly: two columns on
 *       contract_executions (assembler_action_index, fee_payment_mode) and a
 *       (source_id, code_hash) index on contracts, shipped by a dated migration.
 *       Neither column enters a block-hash preimage, but a v7 follower has no
 *       column to receive the streamed assembler_action_index, so the rows the
 *       completing carrier writes from DEPLOY_DEFERRED_ASSEMBLY on cannot apply
 *       there. Decoder is unaffected and stays at 3.
 *   9 - (indexer only) ROLLCALL v1 gates: a new close_block-scoped table
 *       rollcall_gates (one row per verified signer of a rolled epoch, its
 *       re-signed gate list) and a nullable gates column on rollcall_signers,
 *       shipped by the 2026-09-07-rollcall-gates migration. Neither enters a
 *       block-hash preimage, but a v8 follower has no table to receive the
 *       streamed gates rows the epoch close writes from ROLLCALL_GATES_ACTIVATION
 *       on, and the rules-aware attestation set it derives would then differ
 *       from its source. Decoder is unaffected and stays at 3.
 *  10 - (indexer) frontier catch-up: every replicated-DDL migration dated on or
 *       before MIGRATION_FRONTIER.indexer is accounted for at this version. The
 *       history above had drifted behind the migration ledger (entries named the
 *       migrations that motivated a bump, so DDL that landed without one was
 *       recorded nowhere), and the backlog folded in here is what a v9 follower
 *       can be missing: the utf8mb4 widenings of the raw wire and user-text
 *       columns across ~35 replicated tables (2026-08-19, 2026-09-02) plus
 *       index_memos.memo, which truncate or reject a 4-byte character a migrated
 *       source stores; the anchor_actions primary key restated over
 *       (action_index, section_index) (2026-08-28), which is what lets a
 *       multi-section anchor apply at all; the destroys UNIQUE action_index drop
 *       (2026-08-15) and the destroys/sends leg_ordinal column (2026-09-09),
 *       without which a multi-leg row hits ER_DUP_ENTRY under ClientApplier's
 *       plain INSERT; new replicated tables escrow_leaf_journal,
 *       contract_delegation_rotations and the ROLLCALL set (rollcalls,
 *       rollcall_signers, rollcall_absences); added columns on attests
 *       (relay origin, relay identity index, batch action_index and chunk
 *       columns), gated_files, lists.memo, attest_validator_stats,
 *       validator_rewards, anchor_reward_reconcile_log, prices v2 batch,
 *       markets native-coin side, contracts meta, and the pubkeys uncompressed
 *       widening. None of it enters a block-hash preimage; all of it changes
 *       which streamed rows a follower can store.
 *  11 - (indexer only) the XCHAIN bridge and token-bridge set. Two new replicated
 *       tables: `xbridges`, the local action record for every user-broadcast XBRIDGE
 *       (v0 lock, v1 burn, v3 token lock, v4 bridged-copy burn), and
 *       `bridge_settlements`, the local idempotency and rollback record for every
 *       applied settle leg and every applied policy snapshot (both stream:action,
 *       shipped by the 2026-09-12-bridge-tables migration alongside the two
 *       hub-mirrored tables, which never ride the wire). Plus the ISSUE format 7
 *       bridge opt-in columns of 2026-09-12-token-bridge-fields: raw wire strings
 *       `bridge_chains` / `min_depth` / `lock_bridge` on `issues`, and the parsed
 *       `bridge_chains` / `min_depth` / `lock_bridge` / `bridged` on `tokens`. A v10
 *       follower has no table to receive a streamed lock, burn or settlement and no
 *       column to receive the streamed opt-in fields, so it would apply neither the
 *       source side nor the destination side of a transfer and would answer
 *       bridgeability from an empty column while its source refuses the same lock.
 *       Also folded in here, having landed on the old frontier date without a bump of
 *       its own: `price_snapshots.batch_block_time` and its
 *       (coin_pair, batch_block_time, round_number) index
 *       (2026-09-11-price-snapshots-batch-block-time). price_snapshots is hub-mirrored
 *       rather than wire-replicated, so it changes nothing a follower can store and the
 *       gate never flagged it; it is named so the frontier move does not bury it.
 *       Nothing here enters a block-hash preimage: the bridge tables are action-derived
 *       and the format-7 fields are derived from `issues`, which actions_hash already
 *       covers. Decoder is unaffected and stays at 4.
 *   4 - (decoder only) `transactions.data` converted to utf8mb4 by the
 *       2026-08-10-action-data-utf8mb4 migration. `transactions` is in the
 *       replicated decoder set, and an unmigrated replica quarantines a
 *       non-BMP ACTION its source stored, so the two disagree on chain state
 *       rather than merely lagging; that migration is a coordinated stop-the-
 *       decoders window, and this bump is what makes the ordering enforced
 *       instead of advisory. The 2026-07-24 pubkeys widening rides along.
 *       Indexer is unaffected by this key and stays at 11.
 *  12 - (indexer only) `leg_ordinal SMALLINT UNSIGNED NOT NULL DEFAULT 0` added to
 *       `destroys` and `sends`, plus a composite (action_index, leg_ordinal) index
 *       on each, by the 2026-09-13-destroys-sends-leg-ordinal migration. Both
 *       tables are stream:action wire-replicated and a multi-leg SEND or DESTROY
 *       writes one row per leg under a single action_index, so the column is where
 *       the broadcast order of those legs is recorded. A v11 follower has no column
 *       to receive the streamed value: under ClientApplier's strict apply the row
 *       fails the block, and where it flows through, every leg lands on the implicit
 *       default and the follower answers leg order from nothing while its source
 *       answers from the wire. Nothing here enters a block-hash preimage: `destroys`
 *       and `sends` are DERIVED in src/table_lifecycle.js, a deterministic projection
 *       of already-hashed actions in no hash class of their own, rolled back by
 *       `action_index >= ?`, which is agnostic to the row's column set. The
 *       migration is mode=auto, so it self-heals fleet-wide on the forced restart.
 *       Decoder is unaffected and stays at 4.
 *  13 - (indexer only) `list_transfers`, a new table (transferred-list ownership
 *       history, LIST format 3) created by the 2026-10-01-list-transfers migration.
 *       It is stream:action wire-replicated, so a v12 follower has no table to
 *       receive the streamed rows and fails the block under ClientApplier's strict
 *       apply. Nothing here enters a block-hash preimage: `list_transfers` is
 *       DERIVED in src/table_lifecycle/action_tables.js and rolled back by
 *       `action_index >= ?`. No row is written below LIST_TRANSFER_ACTIVATION, and
 *       the migration is mode=auto.
 *       Also folded in here, having landed inside the same frontier move without a
 *       bump of its own: `list_share_mirrors`, a stream:action table (DERIVED, rolled
 *       back by `action_index >= ?`) created by the 2026-09-30-list-share-tables
 *       migration beside the hub-mirrored `list_snapshots`, which never rides the
 *       wire. A v12 follower has no table to receive its streamed rows either.
 *       Unlike list_transfers, that migration is mode=manual
 *       deploy-precondition=required: it does not self-heal on the forced restart,
 *       and the indexer refuses to start until it has run. Decoder is unaffected and
 *       stays at 4.
 *  14 - (indexer only) `list_metas`, a new table for resolved LIST names and
 *       descriptions created by the 2026-10-01-list-metas migration. It is
 *       stream:action wire-replicated, so a v13 follower has no table to receive
 *       the streamed rows and fails the block under ClientApplier's strict apply.
 *       Nothing here enters a block-hash preimage: `list_metas` is DERIVED in
 *       src/table_lifecycle/action_tables.js and rolled back by
 *       `action_index >= ?`. No row is written below LIST_META_ACTIVATION, and
 *       the migration is mode=auto. Decoder is unaffected and stays at 4.
 *  15 - (indexer only) secondary indexes added by the 2026-10-06-resolved-block-idx
 *       migration: (version, resolved_block) on `attests` and `xcalls`, and
 *       resolved_block and callback_due_block on `polls`, so the per-block state-hash
 *       collectors, the resolved-row sync reads and the reorg resets stop scanning
 *       whole tables. A v14 follower can still store every streamed row; the bump
 *       records the index change as this file's rule requires, and an aged follower
 *       gains the same four indexes at startup from ensureReplicaBlockIndexes.
 *       Nothing here enters a block-hash preimage. The migration is mode=auto.
 *       Decoder is unaffected and stays at 4.
 * Index-only frontier record (no version bump): the
 *       2026-10-07-ledger-covering-index migration adds non-unique
 *       (tick_id, action_index, amount) covering indexes to `credits`, `debits`
 *       and `escrows`. It changes neither replicated columns nor payload shape,
 *       so an older follower can still store every streamed row.
 *  16 - (indexer only) the forward-dated 2026-10-08-token-bridge-fields
 *       migration is the byte-identical re-key of the retired
 *       2026-09-12-token-bridge-fields migration. It adds the ISSUE format 7 bridge
 *       opt-in columns to the wire-replicated `issues` and `tokens` tables:
 *       bridge_chains, min_depth and lock_bridge on both, plus bridged on tokens.
 *       These shapes were first versioned at 11, so an installation that applied
 *       the retired migration has no live schema change. An installation that
 *       missed it can still identify as v15 without the columns, however; this bump
 *       forces a schema refresh before it accepts those rows. The same frontier date
 *       carries 2026-10-08-state-tree-roots-block-index-idx, a non-unique secondary
 *       index on the follower-derived `state_tree_roots` table, so it is recorded
 *       index-only. Decoder is unaffected and stays at 4.
 *  17 - (indexer only) `bet_edits`, a new table (BET format 4 membership-list
 *       edits) created by the 2026-10-09-bet-edits migration. It is stream:action
 *       wire-replicated, so a v16 follower has no table to receive the streamed
 *       rows and fails the block under ClientApplier's strict apply. It is DERIVED
 *       in src/table_lifecycle/action_tables.js and rolled back by
 *       `action_index >= ?`. The same frontier date carries
 *       2026-10-09-remote-token-snapshots, which touches no wire-replicated table.
 *       Decoder is unaffected and stays at 4.
 *  18 - (indexer) and 5 - (decoder): BIGINT values past Number.MAX_SAFE_INTEGER
 *       travel as their exact base-10 string instead of a rounded JSON Number
 *       (src/util/wire_codec.js bigIntTypeCast, installed on the shared pool);
 *       safe integers are still JSON Numbers, so no row below 2^53 changes on
 *       the wire. The columns this reaches are the unsigned 64-bit ones the
 *       protocol accepts up to 2^64-1: `expiration` on orders, swaps,
 *       dispensers, their edit tables and coinpay_obligations, bet_feeds
 *       `deadline`, `refund_window` and `expire_at`, tokens
 *       `callback_block`, `mint_start_block` and `mint_stop_block`, and
 *       decoder `dispensers.expiration`. The shared pool serves both dbTypes,
 *       so both keys advance together. No DDL is involved and either side can
 *       store either form; the bump is what pairs the two ends, because an
 *       older follower reads its own rows back rounded and an older server
 *       sends them rounded, so a mixed pair would disagree on exactly these
 *       values with nothing to say why. Rows a follower already stored rounded
 *       are not rewritten by this change; they are corrected by a re-snapshot.
 * Index-only frontier record (no version bump): the
 *       2026-10-14-anchor-block-doge-and-checkpoint-block-idx migration adds a
 *       non-unique (block_index_doge) secondary index to the stream:action
 *       `anchor_actions` table. It changes neither replicated columns nor payload
 *       shape, so an older follower can still store every streamed row. Its second
 *       statement, a non-unique (chain, network, block_index) index, lands on the
 *       hub-mirrored `state_checkpoints`, which never rides the wire. The same
 *       frontier date carries 2026-10-14-price-snapshots-refchain-block-idx (an
 *       index on the hub-mirrored `price_snapshots`) and
 *       2026-10-14-remote-token-admission (three admit_block_* columns on the
 *       hub-mirrored `remote_token_snapshots`), which touch no wire-replicated
 *       table. All three migrations are mode=auto. Indexer stays at 18 and decoder
 *       stays at 5.
 * Index-only frontier record (no version bump): the
 *       2026-10-17-ledger-address-tick-amount-index migration adds non-unique
 *       (address_id, tick_id, amount) secondary indexes to `credits` and `debits`.
 *       It changes neither replicated columns nor payload shape, so an older
 *       follower can still store every streamed row. The
 *       2026-10-17-dispenser-statuses-dispenser-action-idx migration adds a non-unique
 *       (dispenser_action_index, action_index) secondary index to `dispenser_statuses`
 *       that changes neither the replicated column set nor the payload shape. The
 *       same frontier date carries
 *       2026-10-17-dispensers-sweeps-column-order, whose MODIFY ... AFTER column
 *       reordering on `dispensers` and `sweeps` changes neither the replicated column
 *       set nor the payload shape. Indexer stays at 18 and decoder stays at 5.
 *  19 - (indexer only) nullable `pre_archive_status_id` was added to the
 *       stream:action `anchor_actions` table by the
 *       2026-10-18-anchor-actions-pre-archive-status migration. It journals the
 *       status held before an archive failure stamps a surviving head
 *       `invalid_archive`, allowing rollback to restore that exact status and clear
 *       the journal. A v18 follower has no column for the streamed value and fails
 *       strict apply with an unknown-column error. The migration is mode=auto, so
 *       the forced schema refresh carries the column onto followers. Decoder is
 *       unaffected and stays at 5.
 * Index-only frontier record (no version bump): the
 *       2026-10-19-bridge-escrow-anchor-axis-checkpoint-idx migration adds a
 *       non-unique (chain, network, snapshot_block) secondary index to the
 *       stream:action `anchor_actions` table. It changes neither replicated columns
 *       nor payload shape, so an older follower can still store every streamed row.
 *       Its second statement, the same non-unique index, lands on the hub-mirrored
 *       `state_checkpoints`, which never rides the wire. The migration is
 *       mode=auto. Indexer stays at 19 and decoder stays at 5.
 *  20 - (indexer only) `rollcall_actions`, a new table (one row per valid ROLLCALL
 *       action) created by the 2026-10-21-rollcall-actions migration. It is
 *       stream:action wire-replicated, so a v19 follower has no table to receive the
 *       streamed rows and fails the block under ClientApplier's strict apply. It is
 *       DERIVED in src/table_lifecycle/action_tables.js and rolled back by
 *       `action_index >= ?`. The migration is mode=auto, so the forced schema refresh
 *       creates the table on followers. Decoder is unaffected and stays at 5.
 *  21 - (indexer only) `index_tickers` unique key widens from tick(200) to tick(250)
 *       (2026-10-23-index-tickers-full-tick-prefix). It is stream:index wire-replicated,
 *       and above TICK_NORMALIZE_ACTIVATION two names that share their first 200
 *       characters both stream. ClientApplier uses INSERT IGNORE for this table, so a
 *       v20 follower still on tick(200) silently drops the second row. Sync runs no
 *       indexer migrations; ensureReplicaTickersTickKey in src/db/index.js widens the
 *       replica key during schema repair. Widening does not recover a row already dropped.
 *       Decoder is unaffected and stays at 5.
 *  22 - (indexer only) `index_memos.memo` collation utf8mb4_general_ci to
 *       utf8mb4_nopad_bin (2026-11-01-index-memos-binary-collation). Memo text that
 *       differs only in case, by a 4-byte character or by trailing spaces now interns
 *       as separate rows, so a v21 follower still on general_ci hits ER_DUP_ENTRY on
 *       the UNIQUE memo key when those rows stream. Memo text enters no block-hash
 *       preimage. The migration is mode=manual, as the 2026-08-19 memo widening was
 *       when v10 folded it. Decoder is unaffected and stays at 5.
 *  23 - (indexer only) multipart FILE persistence: three new replicated tables,
 *       `file_manifests`, `file_parts` and `file_completions`, shipped by the
 *       2026-11-15-file-multipart-tables migration. A v22 follower lacks the tables
 *       and cannot apply streamed multipart metadata, parts or assembly results.
 *       Decoder is unaffected and stays at 5.
 * Index-only frontier record (no version bump): two 2026-11-16 migrations add
 *       non-unique secondary indexes only. 2026-11-16-mappings-actions-address-history-idx
 *       adds (type_id, id, action_index) to the stream:action `mappings_actions`
 *       table, and 2026-11-16-price-snapshots-pair-status-ts-index adds
 *       (coin_pair, status, block_timestamp, price) to the hub-mirrored
 *       `price_snapshots`, which never rides the wire. Neither changes replicated
 *       columns nor payload shape, so an older follower can still store every
 *       streamed row. Both are mode=auto. Indexer stays at 23 and decoder stays at 5.
 *  24 - (indexer only) multipart FILE uploads are uncapped by the replicated
 *       schema: `file_manifests.total_bytes` widens to BIGINT UNSIGNED, the
 *       `filled_at_manifest` and `fill_ordinal` counter columns are added, and
 *       three secondary indexes support source-hash lookup, fill ordering and
 *       manifest completion lookup. A v23 follower would refuse a TOTAL_BYTES
 *       value above 4,294,967,295 and lacks both counters. The
 *       2026-11-17-file-multipart-uncapped migration is mode=auto, but followers run
 *       no indexer migrations: schema refresh adds the counters, while
 *       ensureReplicatedColumns widens total_bytes on existing replicas. Decoder is
 *       unaffected and stays at 5.
 *
 * Index-only frontier record (no version bump): the
 *       2026-11-19-vote-watermark-action-index-idx migration adds non-unique
 *       (poll_index, action_index) and (tick_id, action_index) secondary indexes to
 *       `votes` and `vote_delegations`. It changes neither replicated columns nor
 *       payload shape, so an older follower can still store every streamed row.
 *       The same frontier date carries 2026-11-19-pending-hub-pushes-widen-payload,
 *       which widens the hub-push queue `pending_hub_pushes` that never rides the wire.
 *       Its pin covers the file with its deploy-precondition header token, which matches
 *       the indexer checksum rebaseline and leaves the ALTER TABLE body as accounted.
 *       Indexer stays at 24 and decoder stays at 5.
 *
 * Index-only frontier record (no version bump): the
 *       2026-12-01-state-tree-nodes-drop-child-indexes migration drops the
 *       non-unique left_hash and right_hash secondary indexes from
 *       `state_tree_nodes`. It changes neither replicated columns nor payload
 *       shape, so an older follower can still store every streamed row. Indexer
 *       stays at 24 and decoder stays at 5.
 *
 * MIGRATION_FRONTIER is the machine-readable half of that accounting: `through`
 * is the newest migration DATE whose replicated DDL is folded into the version
 * above. `before` names the earlier files with replicated DDL so a newly added
 * back-dated migration cannot hide behind the cursor, and `accounted` names the
 * migration files bearing exactly the frontier date (dates are not unique, so
 * the tail has to be enumerated too). `hashes` pins the reviewed content of each
 * accounted file. `indexOnly` identifies the accounted files that did not receive
 * a version bump, so the gate also verifies their replicated DDL remains
 * non-unique secondary-index changes only. `indexDrops` records reviewed drop
 * evidence that is valid only while the same file's content hash remains pinned.
 * test/unit/schema_version_gate.test.js reads both, walks the sibling migration
 * ledgers, and fails when an unrecorded migration carries DDL against a
 * wire-replicated table of that dbType while the frontier stands still. Pure-DML
 * backfills do not change what a follower can store and are not flagged. Per the
 * operator ruling of 2026-09-09,
 * payload-affecting DDL requires a bump carried by the next fleet release because
 * the version decides what peers ACCEPT. A reviewed non-unique secondary-index-only
 * migration can advance the frontier without a bump when an accounting comment names
 * the migration and records that it changes neither replicated columns nor payload shape.
 *
 ********************************************************************/

const SCHEMA_VERSION = { indexer: 24, decoder: 5 };

const MIGRATION_FRONTIER = {
    indexer: {
        through: '2026-12-01',
        before: [
            '2026-05-30-balances-composite-index.sql',
            '2026-06-03-unique-full-column-index-addresses.sql',
            '2026-06-13-attests-request-status-add-rejected.sql',
            '2026-06-17-attests-drop-unique-request-id-version.sql',
            '2026-06-19-index-tables-add-block-index.sql',
            '2026-06-21-index-tables-block-index-secondary-idx.sql',
            '2026-06-23-tokens-action-index-idx.sql',
            '2026-06-23-validator-rewards-block-index-idx.sql',
            '2026-06-26-cross-chain-settlements-block-index-idx.sql',
            '2026-06-26-unstakes-cooldown-status-composite-idx.sql',
            '2026-06-27-polls-weight-mode-add-quadratic-time-weighted.sql',
            '2026-07-03-votes-append-only-unique-idx.sql',
            '2026-07-05-contract-index-columns-nullable.sql',
            '2026-07-05-polls-binding-callback-columns.sql',
            '2026-07-07-tick-id-columns-nullable.sql',
            '2026-07-10-contract-state-bin-key-index.sql',
            '2026-07-13-balances-drop-redundant-address-id-index.sql',
            '2026-07-15-markets-dedup-unique-pair.sql',
            '2026-07-15-sweeps-drop-legacy-escrows-column.sql',
            '2026-07-16-reposition-state-key-bin.sql',
            '2026-07-17-attests-add-responsible-set-json.sql',
            '2026-07-17-polls-callback-delay-columns.sql',
            '2026-07-18-reward-tables-source-block-composite-idx.sql',
            '2026-07-18-status-tables-status-action-composite-idx.sql',
            '2026-07-19-anchor-actions-publisher-attestation-columns.sql',
            '2026-07-19-events-reorg-marker-witness-columns.sql',
            '2026-07-24-pubkeys-widen-uncompressed.sql',
            '2026-07-26-bet-cancel-resolve-status-tables.sql',
            '2026-07-28-escrow-leaf-journal-table.sql',
            '2026-07-29-gated-files-threshold-and-publisher.sql',
            '2026-07-30-attests-add-relay-origin-columns.sql',
            '2026-08-10-bet-cancel-resolve-standalone-indexes.sql',
            '2026-08-11-attests-relay-identity-index.sql',
            '2026-08-12-validator-rewards-derive-block-index.sql',
            '2026-08-13-contract-delegation-rotations-table.sql',
            '2026-08-15-destroys-drop-unique-action-index.sql',
            '2026-08-15-lists-add-memo.sql',
            '2026-08-19-attest-validator-stats-surrogate-id.sql',
            '2026-08-19-files-name-index.sql',
            '2026-08-19-utf8mb4-index-memos-memo.sql',
            '2026-08-19-utf8mb4-user-text-columns.sql',
            '2026-08-24-validator-rewards-round-qualifier.sql',
            '2026-08-26-prices-add-v2-batch-columns.sql',
            '2026-08-28-anchor-actions-section-index-pk.sql',
            '2026-08-30-rollcall-tables.sql',
            '2026-09-02-utf8mb4-raw-wire-fields-not-null.sql',
            '2026-09-02-utf8mb4-raw-wire-fields.sql',
            '2026-09-03-attests-batch-action-index.sql',
            '2026-09-03-attests-batch-chunk-columns.sql',
            '2026-09-07-rollcall-gates.sql',
            '2026-09-08-deploy-deferred-assembly.sql',
            '2026-09-10-markets-native-coin-side.sql',
            '2026-09-11-contract-meta-columns.sql',
            '2026-09-12-bridge-tables.sql',
            '2026-09-13-destroys-sends-leg-ordinal.sql',
            '2026-09-30-list-share-tables.sql',
            '2026-10-01-list-metas.sql',
            '2026-10-01-list-transfers.sql',
            '2026-10-06-resolved-block-idx.sql',
            '2026-10-07-ledger-covering-index.sql',
            '2026-10-08-token-bridge-fields.sql',
            '2026-10-09-bet-edits.sql',
            '2026-10-14-anchor-block-doge-and-checkpoint-block-idx.sql',
            '2026-10-17-dispenser-statuses-dispenser-action-idx.sql',
            '2026-10-17-dispensers-sweeps-column-order.sql',
            '2026-10-17-ledger-address-tick-amount-index.sql',
            '2026-10-18-anchor-actions-pre-archive-status.sql',
            '2026-10-19-bridge-escrow-anchor-axis-checkpoint-idx.sql',
            '2026-10-21-rollcall-actions.sql',
            '2026-10-23-index-tickers-full-tick-prefix.sql',
            '2026-11-01-index-memos-binary-collation.sql',
            '2026-11-15-file-multipart-tables.sql',
            '2026-11-16-mappings-actions-address-history-idx.sql',
            '2026-11-16-price-snapshots-pair-status-ts-index.sql',
            '2026-11-17-file-multipart-uncapped.sql',
            '2026-11-19-pending-hub-pushes-widen-payload.sql',
            '2026-11-19-vote-watermark-action-index-idx.sql'
        ],
        accounted: [
            '2026-12-01-state-tree-nodes-drop-child-indexes.sql'
        ],
        hashes: {
            '2026-12-01-state-tree-nodes-drop-child-indexes.sql': 'b3d96fa223c1e30ecb8c853b1c328ac3387d891c7f0e8eaba63620721a37b6c1'
        },
        indexOnly: [
            '2026-12-01-state-tree-nodes-drop-child-indexes.sql'
        ],
        indexDrops: {
            '2026-12-01-state-tree-nodes-drop-child-indexes.sql': {
                state_tree_nodes: {
                    idx_left_hash: 'nonunique',
                    idx_right_hash: 'nonunique'
                }
            }
        }
    },
    decoder: {
        through: '2026-08-22',
        before: [
            '2026-05-28-unique-index-tables.sql',
            '2026-06-02-widen-ids-to-bigint.sql',
            '2026-06-13-dispensers-expiration-bigint.sql',
            '2026-06-15-events-data-mediumtext.sql',
            '2026-06-17-pubkeys-add-monotonic-id.sql',
            '2026-07-24-pubkeys-widen-uncompressed.sql',
            '2026-08-10-action-data-utf8mb4.sql'
        ],
        accounted: [
            '2026-08-22-mempool-first-seen.sql'
        ],
        hashes: {
            '2026-08-22-mempool-first-seen.sql':
                '65baa4b8645ac2de43de0291a2e9d0bac3d8dce83f4884894e2da6d19683b729'
        }
    }
};

module.exports = { SCHEMA_VERSION, MIGRATION_FRONTIER };
