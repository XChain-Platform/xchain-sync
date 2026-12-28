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
 * XChain Sync - Current Snapshot Schema Versions
 *
 * Version history continued from version.js:
 *  25 - (indexer only) four nullable columns added to the stream:block `blocks` table by the
 *       2026-12-03-attest-mirror-lap-position migration: attest_mirror_lap_start,
 *       attest_mirror_lap_rows, attest_mirror_lap_after_block and attest_mirror_lap_after_action.
 *       They hold the resumable position of the ATTEST mirror lap scan, which the source writes onto
 *       the row of the block that produced it from ATTEST_MIRROR_LAP_SCAN_ACTIVATION on, so a reorg
 *       that deletes the row rewinds the scan with it. No follower reads them, but sync has no local-only
 *       column class: the source streams `blocks` with SELECT * and ClientApplier names the row's own keys,
 *       so the four keys ride every blocks row from the moment the source migrates, NULL below the activation.
 *       A v24 follower has no column for them and fails the block with an unknown-column error until a schema
 *       refresh adds them from the source DDL. They stay in the blocks content-parity window, so a replica that
 *       dropped them reads as divergent. Nothing enters a block-hash preimage: `blocks` carries the hash ids and
 *       is in no hash class. The migration is mode=auto. The same frontier date carries the non-unique secondary
 *       index from 2026-12-03-deploy-chunk-bounded-read-index on `deploy_chunks`, recorded index-only. Decoder
 *       is unaffected and stays at 5.
 *
 *  26 - (indexer only) archive anchor rows now carry nullable `body_sha256`, the SHA-256 of the
 *       decompressed archive body JSON, added by the 2026-12-06-anchor-actions-body-sha256 migration.
 *       A v25 follower has no column to store the digest and drops the value that archive wrapper
 *       verification needs. The migration is mode=auto, ships with the next fleet release, and leaves decoder at 5.
 *
 *  27 - (indexer only) archive anchor rows now carry nullable `row_root` and `row_count`, the
 *       form-2 archive row commitment added by the 2026-12-19-anchor-actions-row-root migration.
 *       A v26 follower has no columns to store them and fails the anchor_actions row with an
 *       unknown-column error until a schema refresh adds them from the source DDL. The same
 *       frontier date carries 2026-12-19-anchor-root-row-mirror, which creates the hub-mirrored
 *       anchor_root_batches and anchor_root_rows tables; they reach an indexer from the hub feed,
 *       never from the sync wire, so they change no replicated payload. Both migrations are
 *       mode=auto and ship with the next fleet release. Decoder is unaffected and stays at 5.
 *
 *  28 - (indexer only) ANCHOR v4 checkpoint sections now carry nullable
 *       `supersedes_from` and `rules_digest` columns on the stream:action
 *       `anchor_actions` table, added by the
 *       2026-12-23-anchor-actions-supersession-marker migration. A v27 follower
 *       has no columns for the signed marker pair and fails the row with an
 *       unknown-column error until a schema refresh adds them from the source DDL.
 *       The same frontier date carries 2026-12-23-coinpay-statuses-composite-idx,
 *       which changes only non-unique secondary indexes and therefore changes
 *       neither replicated columns nor payload shape. Both migrations are mode=auto
 *       and ship with the next fleet release. Decoder is unaffected and stays at 5.
 *
 *  29 - (indexer only) `orders.match_price_key` and the generated
 *       `index_tickers.tick_lower` projection are added by the December 26 release.
 *       A v28 follower cannot store the order key and would try to insert the generated
 *       ticker projection, so the version bump forces schema healing before rows apply.
 *       The same frontier carries non-unique ledger, list, order and swap read indexes.
 *       Decoder is unaffected and stays at 5.
 *
 * Index-only frontier record (no further version bump):
 *       2026-12-05-explorer-read-indexes adds only non-unique secondary indexes to
 *       the replicated `blocks`, `contracts` and `contract_executions` tables, so it
 *       changes neither replicated columns nor payload shape. The same frontier date
 *       carries 2026-12-05-stats-read-model-tables, which creates only the
 *       operator-local `stats_*` tables that never ship. Indexer stays at 26 and
 *       decoder stays at 5.
 *
 * MIGRATION_FRONTIER is the machine-readable half of that accounting: `through`
 * is the newest migration DATE whose replicated DDL is folded into the version
 * above. `before` names the earlier files with replicated DDL so a newly added
 * back-dated migration cannot hide behind the cursor, and `accounted` names the
 * migration files bearing exactly the frontier date (dates are not unique, so
 * the tail has to be enumerated too). `hashes` pins the reviewed content of each
 * accounted file. `indexOnly` identifies reviewed files that did not receive a
 * version bump; while they are in the accounted tail, the gate verifies their
 * replicated DDL remains non-unique secondary-index changes only. `historicalHashes`
 * retains the reviewed content pins when a newer frontier moves those files into
 * `before`. `indexDrops` records reviewed drop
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

const MIGRATION_FRONTIER = require('./migration_frontier');

const SCHEMA_VERSION = { indexer: 29, decoder: 5 };

module.exports = { SCHEMA_VERSION, MIGRATION_FRONTIER };
