# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- The linked file tests are split into smaller parts.

### Fixed

- A block with many actions no longer stops a copy on the read of its changed tokens.
- A file linked to a token in a later block now shows on the token on copies too.
- Copies that already miss such a link repair themselves at a routine row count check.

## [1.0.13] - 2026-12-28

### Changed

- Copies carry the new match price and lowercase token columns of the indexer.
- Escrow totals of a block are read in groups, with the same result.
- Armed ATTEST_CHAIN_RESPONSE_END on BTC:testnet at 169121.
- Armed METERED_SIZE_LIMIT_ACTIVATION on BTC:mainnet at 982272.
- Armed METERED_SIZE_LIMIT_ACTIVATION on LTC:mainnet at 3238988.
- Armed METERED_SIZE_LIMIT_ACTIVATION on DOGE:mainnet at 6520420.
- Armed METERED_SIZE_LIMIT_ACTIVATION on BTC:testnet at 169121.
- Armed METERED_SIZE_LIMIT_ACTIVATION on LTC:testnet at 5206175.
- Armed METERED_SIZE_LIMIT_ACTIVATION on DOGE:testnet at 68219171.
- Armed VM_ALLOCATION_METER_ACTIVATION on BTC:mainnet at 982272.
- Armed VM_ALLOCATION_METER_ACTIVATION on LTC:mainnet at 3238988.
- Armed VM_ALLOCATION_METER_ACTIVATION on DOGE:mainnet at 6520420.
- Armed VM_ALLOCATION_METER_ACTIVATION on BTC:testnet at 169121.
- Armed VM_ALLOCATION_METER_ACTIVATION on LTC:testnet at 5206175.
- Armed VM_ALLOCATION_METER_ACTIVATION on DOGE:testnet at 68219171.
- Armed VM_NATIVE_DEPTH_ACTIVATION on BTC:mainnet at 982272.
- Armed VM_NATIVE_DEPTH_ACTIVATION on LTC:mainnet at 3238988.
- Armed VM_NATIVE_DEPTH_ACTIVATION on DOGE:mainnet at 6520420.
- Armed VM_NATIVE_DEPTH_ACTIVATION on BTC:testnet at 169121.
- Armed VM_NATIVE_DEPTH_ACTIVATION on LTC:testnet at 5206175.
- Armed VM_NATIVE_DEPTH_ACTIVATION on DOGE:testnet at 68219171.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on BTC:mainnet at 982272.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on LTC:mainnet at 3238988.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on DOGE:mainnet at 6520420.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on BTC:testnet at 169121.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on LTC:testnet at 5206175.
- Armed ATOMIC_FEE_RATE_POLICY_ACTIVATION on DOGE:testnet at 68219171.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on BTC:mainnet at 982272.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on LTC:mainnet at 3238988.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on DOGE:mainnet at 6520420.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on BTC:testnet at 169121.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on LTC:testnet at 5206175.
- Armed CHUNK_REVEAL_POLICY_ACTIVATION on DOGE:testnet at 68219171.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on BTC:mainnet at 982272.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on LTC:mainnet at 3238988.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on DOGE:mainnet at 6520420.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on BTC:testnet at 169121.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on LTC:testnet at 5206175.
- Armed CPFP_DESCRIPTOR_PARITY_ACTIVATION on DOGE:testnet at 68219171.

## [1.0.10] - 2026-12-22

### Changed

- Move the mainnet anchor row-root activation heights earlier so single-transaction anchors switch on sooner.

## [1.0.9] - 2026-12-21

### Added

- Sync replicas support row-root anchors.

### Changed

- Set the anchor row-root activation heights for the 1.0.9 roll.

### Fixed

- Changed market rows apply during the at-tip refresh, so replicas keep markets current.

## [1.0.8] - 2026-12-20

### Fixed

- A failed public key lookup during an equal-tip refresh now stops the refresh instead of writing from an uncertain key set.
- Equal-tip refreshes insert missing public keys without replaying mutable full-dump tables.

## [1.0.7] - 2026-12-19

### Fixed

- Newly revealed public keys reach caught-up replicas without waiting for the next snapshot.

## [1.0.5] - 2026-12-17

### Added

- Mainnet stake weight counts only the five launch validator keys from BTC block 980,200 until a later release lifts the limit.

### Changed

- Bitcoin chain-era attestation responses are unarmed on mainnet, which keeps the mirror path.

### Fixed

- Replicas accept the generated decimal balance columns and add them when they are missing.

## [1.0.4] - 2026-12-15

### Changed

- The vendored coin files carry the BTC 980,200 and DOGE 6,498,500 mainnet genesis and its hashes.

## [1.0.3] - 2026-12-14

### Fixed

- The poller throttle test reads only its own log lines.

## [1.0.2] - 2026-12-10

### Fixed

- Rootless active rotations wait before signer lookup, and sync metadata repair persists pending ranges and refuses writes while a replica is halted.

## [1.0.0] - 2026-12-05

### Added
- The prelaunch address list and the mainnet validator set are filled in.
- The mainnet consensus registry is armed from genesis.
- The SPV state sub-trees arm on mainnet at key collation.
- Mainnet gates sit above genesis and at their dependency heights.

### Changed
- A paginated sync metadata source route is added.
- The indexer schema version is bumped for the ATTEST mirror lap columns.
- Unused state tree child indexes are dropped.
- Launch-state tests and suite title pins are updated.

### Fixed
- Catch-up fails over to the next source when the chosen source stalls or refuses.
- Stalled replica applies and stalled snapshot streams are detected.
- Reorg markers that fork above the poller cursor are published.
- Reorg identity uses durable block times.
- Late Merkle epochs are caught up during live follow.
- A source whose block dissents after the quorum applied it is struck.
- Dispenser dumps require cursor progress.
- The BTC testnet source reorg ceiling is raised to the 5006 decoder depth.
- Lookup page reads fail closed.
- A refused reorg is rewound when a max rollback depth halt is cleared.

### Security
- Source table names are fenced and second-layer gunzip is capped.
- Checkpoint and bootstrap floors are bound.
- The schema DDL grammar is closed, and remote CREATE TABLE text is rebuilt from a strict parse.
- Full snapshot tables outside the replicated registry are refused.
- Source responses are bounded and the WebSocket event queue is capped.
- Subscriber sockets are capped.
- Divergent bootstrap snapshots are refused.
- Log scrubbing now covers headers objects and more secret shapes.

## [0.28.0] - 2026-11-22

### Added
- Replicated multipart FILE manifests, parts and completion rows while keeping decoder-local cursor state out of snapshots.

### Changed
- Advanced the replicated indexer schema version from 21 to 24, so replica clients must update together with their origins; the decoder stays at 5.
- Kept the decoder's transaction index end cursor table operator-local so it never enters snapshots.

### Fixed
- Filtered served checkpoints by chain and network and preserved only transparency leaves supplied by the source.
- Hardened API paging, heartbeats, WebSocket frame limits, shutdown draining and shared rate-limit accounting.
- Backed off replica retry loops during source outages and reduced repeated logs to bounded outage summaries.
- Made bootstrap resolution skip future-stamped archives and pick only real archives as the latest.
- Required batched balance reads to run without MariaDB subquery caching so collation-equivalent keys cannot share sums.

### Security
- Updated vulnerable dependencies, including axios, express, express-rate-limit, ws, zod, qs, serialize-javascript, ip-address, minimatch and glob.

## [0.27.1] - 2026-11-01

### Fixed
- Checkpoint routes now serve only the requested chain and network, so a replica is never handed another chain's checkpoint.

## [0.27.0] - 2026-11-01

### Added
- Sync clients now verify superseding checkpoints, and admit quorum-authorized retroactive rewinds with a per-chain cap.
- Carried the new gate rows, including the LTC admission margin, so the sync map matches the indexer.

### Changed
- Armed this release's testnet gates and keyed the roll-call and supersede gates per testnet chain.
- Checkpoint quorum anchors now default per chain and network, and the live testnet checkpoint validators are pinned.
- Armed ARCHIVE_ROLLCALL_PRESENCE_ACTIVATION on BTC:testnet at 158557.
- Armed ARCHIVE_ROLLCALL_PRESENCE_ACTIVATION on LTC:testnet at 4949697.
- Armed ARCHIVE_ROLLCALL_PRESENCE_ACTIVATION on DOGE:testnet at 68035864.
- Armed CHECKPOINT_SUPERSEDE_ACTIVATION on BTC:testnet at 158557.
- Armed CHECKPOINT_SUPERSEDE_ACTIVATION on LTC:testnet at 4949697.
- Armed CHECKPOINT_SUPERSEDE_ACTIVATION on DOGE:testnet at 68035864.
- Armed ADMIT_CHAIN_MARGIN_ACTIVATION on LTC:testnet at 4949697.

### Fixed
- Sync streams now recover after a source restart, and a persistently short stream table is replaced from the source.
- Orphaned replica price snapshots are now purged in bounded chunks.
- Malformed checkpoints served by a source are now treated as unanchored or waiting, and strict freshness still halts past its bound.
- Sync clients are safer on rollback and apply: rollback state is preserved on error, supersede suffixes are handled, and applier writes are validated.
- Token refold, replicated table and updated-row handling were corrected so replicas match the source after token changes.
- Hub config fetch and server snapshot, poller and recovery reward paths were hardened.

## [0.26.2] - 2026-10-21

### Changed
- Released with the testnet arming patch; this component carries no code change.
- Updated the Node base image to 22.23.4, which fixes ten Node security issues.

## [0.26.1] - 2026-10-21

### Added
- Replicated the new indexer rollcall_actions table and moved the indexer schema version to 20.

### Changed
- Gated catch-up refill, live reorgs and decoder reorgs by the source quorum.

## [0.26.0] - 2026-10-20

### Changed
- Held source-reported reorgs for the same quorum as blocks.
- Moved the replica schema DDL into migrations behind a relocated runner.
- Advanced the indexer migration frontier for the anchor-axis checkpoint index.

### Fixed
- Fixed transaction-state handling, halt clearing and quorum voting.
- Rejected contested quorum timeouts.

## [0.25.0] - 2026-10-18

### Added
- Carried the unstake delegated row journal, anchor checkpoint sequence binding and reassembly arming gate rows.
- Added a dispenser status index and ledger address balance indexes to the replica migration frontier.

### Changed
- Dropped the copies of the retired price batching floor and archive and index map state hash gates.
- Aligned the attest batch link parity classification and refreshed the canonical migration hash.

### Fixed
- Restored the journaled archive status when a replica rolls back.

## [0.24.0] - 2026-10-17

### Added
- Carried the remote token pin, bridged policy, fiat dispenser, token supply and execute fee cap rows, each behind a gate.
- Carried the snapshot burial consensus primitive and the order-match price-cross registry row.

### Changed
- Recomputed every replica block above a durable verified tip before following the source.
- Checked back-dated and edited migrations against the schema version frontier and hashed non-in-place state hash columns.
- Armed ORDER_MATCH_PRICE_CROSS_ACTIVATION on BTC:testnet at 156908.
- Armed ORDER_MATCH_PRICE_CROSS_ACTIVATION on LTC:testnet at 4927400.
- Armed ORDER_MATCH_PRICE_CROSS_ACTIVATION on DOGE:testnet at 68005165.
- Armed REMOTE_TOKEN_ADMISSION_ACTIVATION on BTC:testnet at 156908.
- Armed REMOTE_TOKEN_ADMISSION_ACTIVATION on LTC:testnet at 4927400.
- Armed REMOTE_TOKEN_ADMISSION_ACTIVATION on DOGE:testnet at 68005165.

### Fixed
- Re-derived bridged token state and undid block-keyed flips when a replica rolls back.
- Held and re-verified a committed block whose post-commit verification throws, and held startup until the rollback guard reads.

## [0.23.0] - 2026-10-11

### Added
- Registered the remote token mirror lifecycle and exposed hub consensus hash mismatch in health.
- Persisted rollback guard streaks across restarts and detected indexer reorg event markers.
- Counted the state hash in the multi-source block vote.

### Changed
- Advanced the indexer schema migration frontier and verified shared row copies against the canonical source.
- Excluded the decoder dispenser extension undo table from replication and snapshots.
- Armed ANCHOR_EMPTY_FOLD_REJECT_ACTIVATION on BTC:testnet at 156230.
- Armed ANCHOR_EMPTY_FOLD_REJECT_ACTIVATION on LTC:testnet at 4912984.
- Armed ANCHOR_EMPTY_FOLD_REJECT_ACTIVATION on DOGE:testnet at 67989993.
- Armed COOLDOWN_MATURITY_ESCROW_REVERSAL_ACTIVATION on BTC:testnet at 156230.
- Armed COOLDOWN_MATURITY_ESCROW_REVERSAL_ACTIVATION on LTC:testnet at 4912984.
- Armed COOLDOWN_MATURITY_ESCROW_REVERSAL_ACTIVATION on DOGE:testnet at 67989993.
- Armed DISPENSER_REFILL_POLICY_ACTIVATION on BTC:testnet at 156230.
- Armed DISPENSER_REFILL_POLICY_ACTIVATION on LTC:testnet at 4912984.
- Armed DISPENSER_REFILL_POLICY_ACTIVATION on DOGE:testnet at 67989993.
- Armed ATTEST_RELAY_RESPONSE_DEADLINE_ACTIVATION on BTC:testnet at 1791804379.
- Armed ATTEST_RELAY_RESPONSE_DEADLINE_ACTIVATION on LTC:testnet at 1791804379.
- Armed ATTEST_RELAY_RESPONSE_DEADLINE_ACTIVATION on DOGE:testnet at 1791804379.
- Armed BRIDGE_ROW_FIELDS_TERMINAL_ACTIVATION on BTC:testnet at 156230.
- Armed BRIDGE_ROW_FIELDS_TERMINAL_ACTIVATION on LTC:testnet at 4912984.
- Armed BRIDGE_ROW_FIELDS_TERMINAL_ACTIVATION on DOGE:testnet at 67989993.
- Armed ADMIT_CHAIN_MARGIN_ACTIVATION on DOGE:testnet at 67989993.
- Armed ATTEST_BATCH_HEAD_STATE_HASH_ACTIVATION on BTC:testnet at 156230.
- Armed ATTEST_BATCH_HEAD_STATE_HASH_ACTIVATION on LTC:testnet at 4912984.
- Armed ATTEST_BATCH_HEAD_STATE_HASH_ACTIVATION on DOGE:testnet at 67989993.

### Fixed
- Failed a decoder replica's startup for one chain when its transactions data column is too narrow.
- Cleaned up a rejected client chain registration and skipped an unrecognized indexer coin in client mode.

## [0.22.4] - 2026-10-05

### Changed
- Carried the armed oracle round time activation row from the indexer.
- Synced the gate registry shared rows with the indexer registry.
- Broadened the rollback sweep parity checks to accept bounded sweep queries.

## [0.21.3] - 2026-10-03

### Added
- Added detailed state-hash divergence diagnostics for replica operators.
- Added list sharing tables, lifecycle entries and archive recovery for list snapshots.
- Synchronized the hourly PRICE gate rows.
- Synchronized list names and descriptions across shared-list mirrors.

### Changed
- Keyed token activation gates separately for each testnet chain.
- Synchronized archive recovery and other consensus-bound registry rows with their canonical definitions.
- Armed ANCHOR_BUNDLE_ORDER_ACTIVATION on BTC:testnet at 155001.
- Armed ANCHOR_BUNDLE_ORDER_ACTIVATION on LTC:testnet at 4906040.
- Armed ANCHOR_BUNDLE_ORDER_ACTIVATION on DOGE:testnet at 67962387.
- Armed PRICE_V1_CANONICAL_ACTIVATION on BTC:testnet at 1791061097.
- Armed PRICE_V1_CANONICAL_ACTIVATION on LTC:testnet at 1791061097.
- Armed PRICE_V1_CANONICAL_ACTIVATION on DOGE:testnet at 1791061097.
- Armed STAKE_WEIGHT_COLLATION_ACTIVATION on BTC:testnet at 155001.
- Armed STAKE_WEIGHT_COLLATION_ACTIVATION on LTC:testnet at 4906040.
- Armed STAKE_WEIGHT_COLLATION_ACTIVATION on DOGE:testnet at 67962387.
- Armed ANCHOR_FOLD_ACTIVATION on BTC:testnet at 155001.
- Armed ANCHOR_FOLD_ACTIVATION on LTC:testnet at 4906040.
- Armed ANCHOR_FOLD_ACTIVATION on DOGE:testnet at 67962387.
- Armed ARCHIVE_SECTION_VERDICT_STATE_HASH_ACTIVATION on BTC:testnet at 155001.
- Armed ARCHIVE_SECTION_VERDICT_STATE_HASH_ACTIVATION on LTC:testnet at 4906040.
- Armed ARCHIVE_SECTION_VERDICT_STATE_HASH_ACTIVATION on DOGE:testnet at 67962387.
- Armed LIST_META_ACTIVATION on BTC:testnet at 155001.
- Armed LIST_META_ACTIVATION on LTC:testnet at 4906040.
- Armed LIST_META_ACTIVATION on DOGE:testnet at 67962387.

## [0.21.1] - 2026-10-01

### Added
- Added detailed state-hash divergence diagnostics for replica operators.
- Added list sharing tables, lifecycle entries and archive recovery for list snapshots.
- Synchronized the hourly PRICE gate rows.

### Changed
- Keyed token activation gates separately for each testnet chain.
- Synchronized archive recovery and other consensus-bound registry rows with their canonical definitions.
- Armed the testnet release train at BTC 154566.
- Armed testnet mirror admission producers at BTC 154234, LTC 4903068 and DOGE 67936053.
- Armed testnet mirror admission consumers at BTC 154291, LTC 4903291 and DOGE 67936888.
- Armed the testnet anchor attestation barrier at BTC 154291.
- Armed testnet token bridges at BTC 154567, LTC 4903068 and DOGE 67951140.
- Armed testnet token policy inheritance at BTC 154567, LTC 4903068 and DOGE 67951140.

## [0.21.0] - 2026-09-29

### Added
- Added detailed state-hash divergence diagnostics for replica operators.

### Changed
- Keyed token activation gates separately for each testnet chain.
- Synchronized archive recovery and other consensus-bound registry rows with their canonical definitions.
- Retyped legacy timestamp columns to DATETIME at startup.
- Armed the testnet release train at BTC 154566.
- Armed testnet mirror admission producers at BTC 154567, LTC 4903068 and DOGE 67951140.
- Armed testnet mirror admission consumers at BTC 154614, LTC 4903291 and DOGE 67952082.
- Armed the testnet anchor attestation barrier at BTC 154614.
- Armed testnet token bridges at BTC 154567, LTC 4903068 and DOGE 67951140.
- Armed testnet token policy inheritance at BTC 154567, LTC 4903068 and DOGE 67951140.

## [0.20.1] - 2026-09-23

### Fixed
- Re-slid BTC and DOGE testnet activations with LTC inert, and made replication halt durably on repeated market key conflicts.


## [0.20.0] - 2026-09-17

### Changed
- The vendored registry includes shipped mirror-admission and anchor-attestation barrier heights.
- `carrier_logic_pin_ops --move` can re-pin changed carrier logic and record path and hash transitions atomically.
- Activation modules and fingerprint tooling follow the consolidated consensus layout.

## [0.19.1] - 2026-09-16

### Fixed
- The sync-owned DDL directory resolves to `src/sql/` again after the database class moved into `src/db/`, so the service no longer dies at boot with ENOENT from `verifySyncTables`.

## [0.19.0] - 2026-09-16

### Added
- The follower halts at a platform-train boundary whose rule set this build lacks, before writing the boundary block, and announces the pending verdict on `/status`.
- The bridge lifecycle table and its rollback twin are mirrored, and the replicated schema version moves to indexer schema 11.
- Consensus: the `TRAIN_ACTIVATION` 0.19.0 row, byte-identical to the indexer's registry part, with the identity pin re-derived to match.

### Changed
- The four schema-fetch call sites are named by function instead of line numbers that had drifted.
- Audited transitive packages move to their patched releases (lockfile only).
- Restructured under the platform code-structure standard (feature directories, snake_case files, split test suites, restored comments); consensus identity byte-identical and pinned.

### Fixed
- The replica key rebuilds add the columns they name (`anchor_actions.section_index`, `validator_rewards.round_qualifier`), so one startup finishes both steps instead of deferring to a next start forever.
- A lookup-table repair retires a superseded local row whose natural key blocks the source's row, converging a replica that could never apply it, and still fails loudly when the colliding row is one the source serves.

## [0.18.0] - 2026-09-11

### Added
- A replica row shortfall that survives consecutive equal-height count sweeps escalates once as a distinct persistent-gap alert and is published on `/status` as `replica_gaps`, so a monitor can alert on a follower that agrees on every hash while missing replicated rows.
- The follower carries `src/train_activation.js`, the byte-identical twin of the indexer's platform-train activation gate, held equal by the parity suite.
- Replication presents `SYNC_UPSTREAM_KEY` on every REST call and on the WebSocket handshake, separate from the inbound `SYNC_API_KEY` that guards this process's own API.

### Changed
- The indexer migration frontier accounts for the same-day price-snapshot landing-clock migration, a hub-mirror table that needs no schema version bump.
- The schema version is `{ indexer: 10, decoder: 4 }`, catching the replicated-DDL accounting up to the migration frontier, and a guard suite fails when a replicated-DDL migration lands past that frontier without a bump.

### Fixed
- The reorg sweeps keep a market whose side is the chain's native coin instead of deleting it as a dangling ticker, so a replica no longer diverges from the source after a reorg.
- `HubClient` sends the config cursor one second behind its watermark and re-fetches the full tree when the hub's seq or watermark regresses, so a boundary-second row is never stranded and a restored hub cannot pin stale config.
- The Docker image no longer tries to bake a `.env` file, so the build succeeds on the legacy builder and configuration reaches the container as environment only.

## [0.17.0] - 2026-09-10

### Changed
- Mainnet activation gates, the state-hash, stake-weight collation and archive rollback scope twins included, are armed at genesis under the 2026-09-09 ruling; `ClientRollback` now demands a network.

### Fixed
- A from-zero lookup repair strict-checks SHOW WARNINGS, so a non-PRIMARY collision throws instead of silently dropping the row.
- The ATTEST batch-head verdict flip is carried on the updated_rows forward channel, so a follower is not asked to hash a parent row it was never sent.
- A ServerPoller cursor read fails closed, so a source-database outage counts as a poll failure instead of reading as an idle chain.

## [0.16.0] - 2026-09-08

### Changed
- The indexer schema version is 9: followers must carry the `rollcall_gates` table and the `rollcall_signers.gates` column before they can apply the rows a gates-era epoch close streams; the table is rolled back with the other close-scoped roll-call tables.

## [0.15.3] - 2026-09-08

### Changed
- The indexer schema version is 8: followers must carry the deferred chunked-DEPLOY columns on `contract_executions` before they can apply the rows a completing carrier streams.

## [0.15.2] - 2026-09-07

### Fixed
- A lookup-table hole below the replica cursor is repaired by re-paging that table from zero when the completeness sweep finds it short.
- The append-only events log is left out of the table-count comparison, which could never converge on it.

## [0.15.0] - 2026-09-07

### Added
- `attestation_responses` is registered as a hub-mirror table.
- The bootstrap mirror is vendored instead of living only on the file master.

### Fixed
- The replication-source read asks the hub for unredacted config secrets.
- Replica columns widen from the shared utf8mb4 definition.
- mariadb moved off the cleartext-credential advisory range with the floor pinned in the dependency gate.

### Changed
- The vendored coin registry is resynced from the hub.

## [0.12.0] - 2026-08-30

### Added
- Roll call epoch-close tables are mirrored on the replica.

### Fixed
- The MariaDB connector moves to 3.5.3, closing three high-severity advisories against the pinned 3.5.2.
- A replica's anchor_actions primary key widens to (action_index, section_index).
- The canonical coin registry is re-vendored, and the confirmations floor comes with it.

### Changed
- Price batches are version 0, and the per-round wire is retired.
- The anchor archive-head version set follows the indexer's restart.
- Service logging routes through the shared log shim, one line per console call.

## [0.11.0] - 2026-08-25

### Added
- The bundled consensus pin is verified at API boot, so a host carrying a drifted coin registry halts instead of serving from it.
- The hub-served coin consensus hashes are cross-checked against the local registry, logging a mismatch as a transport-integrity signal.
- The replica-completeness sweep now also runs from the primary source's periodic status tick, so a replica with a single configured source is checked too.

### Fixed
- Replica freshness is read from every replication connection, so a multi-source replica is no longer mistaken for a primary and reported as up to date.
- The stake-weight collation guard now reads its own column strictly instead of through the fail-soft query default, so a transient database fault can no longer turn a fail-closed check into a pass.
- Several guard and cursor reads now refuse a fail-soft empty result instead of treating a transient database fault as an authoritative negative.
- Live block payloads now include the block's state-hash row, so a follower's state hash no longer resolves to null above the last snapshot height.
- The armed-map fingerprint now covers several consensus-critical activation files it previously missed, so a stale copy of one is no longer invisible to the fleet sweep.
- The content-parity check no longer misreports validator reward rows as mismatched, since each replica legitimately assigns them their own local id.
- The documented status endpoint example now uses a chain name instead of a ticker.

## [0.10.0] - 2026-08-18

### Changed
- The escrow locked-balance leaf is armed on testnet from genesis, keeping the client's activation constant level with the fleet; mainnet is unchanged.
- The contract state sub-root is armed from genesis on every testnet, matching the indexer twin; mainnet is unchanged.
- The runtime image is pinned rather than floating.

### Fixed
- The `invalid_archive` replication class keys on the populated chunk height, matching the indexer's repair of the same class (activation-gated).
- Anchor and archive validator rewards materialized at an earlier earn block now ride the forward stream, and the winner-reconcile delete is mirrored, so a live follower actually receives a derived reward.
- A poll's finalization stamp reaches followers, and a rollback re-opens the poll with its callback stamp and timelock re-fire cleared.
- Infra-only sync mode is refused at construction when the client verification stack is on, instead of halting durably on the first filtered live block.
- Table-count verification detects replica-ahead drift, which previously hid un-replicated forward deletes.
- Orphan-stat reporting no longer materializes the node store in memory.
- Internal contract emissions ship in incremental snapshots, with their local id excluded from the content digest.
- SIGTERM drains in-flight work instead of dropping it.
- Code-review round fixes across the sync client (3 files).

### Security
- Raised the brace-expansion and js-yaml dependency floors and the advisory guards that pin them.

## [0.9.0] - 2026-08-14

First release of the XChain Platform release train. Every component in the train
now shares one platform version, so "XChain 0.9.0" names an exact, reproducible
set of software rather than a rough era.

### Changed
- Adopted the platform version stream. This component moves from `1.7.3` to
  `0.9.0`. **The number is lower but the release is newer**: the platform stream
  starts at 0.9.0 for the testnet series, and 1.0.0 is reserved for mainnet.

<!-- ------------------------------------------------------------------------
     Versions BELOW this line are this component's own legacy stream, from
     before the release train. They are kept for history and are NOT comparable
     to the platform versions above: a higher legacy number is an older release.
     ------------------------------------------------------------------------ -->

## [1.7.3] - 2026-08-13

### Fixed
- CORS_ORIGIN is now a comma-separated allowlist instead of being echoed back to every origin.
- Server status no longer certifies a stalled SQL replica as caught up.
- Stake-weighted quorum now rejects a validator entry with a missing or invalid weight instead of silently lowering the quorum threshold.
- Checkpoint verification now requires a valid weight and full commitment roots on every validator entry.
- Indexer public keys now ride every incremental snapshot so replicas no longer freeze at bootstrap height.
- State-commitment and rollback handling picked up several correctness fixes around catch-up, bootstrap resolution, and parity guards.

### Added
- Optional per-table content checksums on /status catch row-count-equal content substitution.
- A new bootstrap-stampede performance scenario exercises concurrent snapshot downloads against the server's shedding logic.
- State-commitment activation heights are now armed for BTC, LTC, and DOGE.
- State-hash gating now covers the token supply and poll-finalization classes.
- The table-lifecycle registry now generates stream topology and rollback table sets directly, so they can no longer drift from the source indexer.
- Hub client requests now carry an API key when one is configured.

### Fixed
- Chain tickers are now normalized consistently across every activation lookup, fixing a mismatch that had halted production replicas and disabled state-commitment roots fleet-wide.
- Each forward-sync batch now reads from a single consistent database snapshot instead of a live, shifting one.
- The hub client's database host fallback now resolves over IPv4 instead of a broken IPv6 default.
- Governance voting tables now replicate per block and roll back correctly on reorg.

### Added
- Poll finalization now replicates to followers, with a matching rollback path.
- New unit coverage pins the exact SQL write modes used for full-dump table inserts.

## [1.7.2] - 2026-07-16

### Fixed
- Burst-built blocks now ship a null state hash through the existing skip gate, avoiding a false halt.
- Escrow action-index wire semantics are now documented consistently everywhere they're referenced.
- Merkle reorg handling now classifies unstreamed tables correctly and heals already-imported copies, backed by a new exhaustiveness guard.
- Dispenser data now streams as one consistent response instead of being reconciled across multiple requests.
- Operator-local table handling now derives from the shared table-lifecycle registry instead of a hand-maintained list.
- Decoder rollback table order now derives from the replicated-tables registry instead of copied literals.
- The orphan-sweep parity guard now derives its checks from the lifecycle registry, including the icons sweep.
- A vacuous decoder-exclusion test was fixed and pinned to the correct table count.

## [1.7.1] - 2026-06-20

### Security
- A reorg deeper than the configured rollback limit now halts the replica instead of silently dropping canonical blocks.
- Contract-stake slash rollback now breaks same-block ties the same way the source does, keeping replicas byte-identical.
- Block hash queries now use a full deterministic sort order, preventing divergent hashes from engine row ordering.
- The admin halt-clear endpoint now fails closed when no API key is configured, and startup logs a warning in open mode.
- Startup now logs an explicit security warning describing the service's data-integrity posture.
- Table names from a remote sync source are now validated before use in SQL, closing a read-injection path.
- A vulnerable dev-only dependency was pinned to a patched version.
- CORS now defaults to disabled instead of allowing any origin.

### Fixed
- A new updated-rows channel replicates in-place mutations to existing rows, closing a permanent divergence class.
- The server poller now resumes its broadcast cursor from the last confirmed block instead of the live tip, so downtime no longer causes skipped blocks.
- Token and address controller events now roll back on reorg and stream per block.
- A reorg now correctly resets an anchor record that had been left in an inconsistent state by an orphaned chunk.
- Five tables that were missing from rollback and per-block streaming were added to both.
- A failed snapshot bootstrap now retries with backoff and fails loudly instead of silently starting from an empty database.
- Schema catch-up now rejects a malformed column definition, closing a DDL-injection path.
- Reorg rollback now purges stale price rows instead of leaving them until the next sync.
- The client now detects a fork at the tip by comparing block hashes and catches up automatically instead of discarding the mismatched block.
- The row-count completeness check now includes the sync-metadata table.
- A server-side reorg now prunes stale transparency-log data, with each invalidated epoch recorded for audit.
- Hub client failures now record which endpoint was tried and why, for better diagnostics.
- Live per-block payloads now carry all interning tables instead of just two, preventing dangling references.
- Test fixtures now clear the mempool table between end-to-end runs.
- The decoder events table is now fully re-dumped on every incremental snapshot, so followers no longer miss new rows.
- A table that should never grow via insert-only streaming was removed from replication, fixing a permanent row-count mismatch.
- Three tables that never existed were removed from rollback and replication, and the real attestation table was added in their place.
- A misnamed attestation-aggregate table reference was corrected so orphan cleanup on reorg actually runs.
- The hub client now sticks with the last responding endpoint instead of retrying the first one every cycle.
- A decoder bootstrap now cross-checks per-table row counts instead of trusting the snapshot blindly.
- The service now gives up waiting on the hub after a configurable timeout instead of retrying forever.
- The dependency lockfile was regenerated to match the declared dependency versions.
- A status gap check no longer races a live event with a redundant catch-up when the source is exactly one block ahead.
- Schema replication now propagates newly added columns and self-heals two ownership columns even when the source is unreachable.
- Balance rebuild steps now rethrow unexpected database errors instead of silently swallowing them.
- Reorg rollback now correctly drops orphaned attestation statistics rows.
- Contract balances now recompute correctly on reorg and whenever relevant tables change.
- Reorg rollback now purges orphaned price rows.
- Two invalid per-block table references that had been silently failing every block were removed.
- A snapshot builder race that could mix data from different block heights was fixed by reading everything in one transaction.
- Startup resume now requests the correct next block, fixing a restart loop.
- Applying an incremental snapshot now recomputes balances when relevant rows are present.
- Several missing tables were added to reorg rollback so orphaned rows no longer survive a reorg.
- Newly added protocol tables from a schema expansion were wired into live block payloads and snapshots.

### Added
- Validator status now reports roster members that have never checked in, and lapsed entries age out gracefully instead of being deleted.
- The health endpoint now reports how stale the service's view of the hub configuration is.
- A configuration template documents every environment variable with safe defaults.
- Database queries now time out instead of being able to hang a pooled connection indefinitely.
- A new health endpoint reports per-database circuit state and returns an error status when any database is unavailable.
- Subscriber status now distinguishes "no data yet" from a genuine caught-up state.
- Subscriber status now reports lag confidence and a structured validator summary.
- The client now compares its own row counts against the source and logs any shortfall.
- A new rollback-coverage test guard fails CI if any replicated table is left unhandled by rollback logic.
- Decoder table lists are now exposed for the rollback-coverage guard to verify.
- Per-subscriber tracking and heartbeats were added, along with a subscriber breakdown on the status endpoint.

### Changed
- Dependency versions are now pinned exactly instead of using flexible ranges, for reproducible installs.
- The snapshot schema version is now tracked per database type so indexer and decoder can advance independently.
- Rate-limiting configuration was updated for compatibility with the current rate-limit library.
- Hub configuration polling is now incremental, reducing per-cycle data transfer.
- A dependency range was aligned with the rest of the platform.
- A backpressure threshold is now configurable by operators instead of hardcoded.
- The Docker image build now fails if the lockfile is out of sync instead of silently drifting.
- Startup failures now log full detail and exit, making crashes visible to process supervisors.
- A rollback query was aligned with the source indexer's equivalent logic.

## [1.7.0] - 2026-04-08

### Added
- Subscribers can now request a lighter "infrastructure-only" sync mode per chain.
- An infrastructure-only table set was defined for the lighter sync mode.
- Broadcast payloads now filter down to infrastructure tables for infra-only subscribers.
- The client now supports configuring sync mode per chain via environment variables.
- Price actions are now replicated like other on-chain actions.

## [1.6.1] - 2026-04-06

### Changed
- Moved the coverage badge to its own line in the README for cleaner formatting.

## [1.6.0] - 2026-04-06

### Added
- Added a Merkle tree utility supporting proof generation and verification.
- Added automatic Merkle root commitment over configurable epoch windows.
- Added a table for storing committed epoch roots.
- Added an endpoint for fetching a Merkle inclusion proof for a block.
- Added an endpoint for fetching the latest committed Merkle root.
- Added rate limiting to the transparency endpoints.
- Added configuration options for epoch size and transparency rate limiting.

## [1.5.2] - 2026-04-05

### Changed
- Moved the mutation-testing configuration files into their own test directory.
- Updated the mutation-testing npm scripts to match the new config paths.

## [1.5.1] - 2026-04-05

### Changed
- Updated the README to match the platform's standard structure and badges.

## [1.5.0] - 2026-04-05

### Added
- Added mutation testing infrastructure with full and quick-run configurations.
- Added npm scripts for running full, quick, and incremental mutation tests.
- Ignored mutation-testing report output in version control.
- Added the mutation-testing dev dependencies.

## [1.4.0] - 2026-04-05

### Added
- Added a performance and load-testing suite covering throughput, snapshots, bootstrap, scaling, sustained sync, catch-up, and rollback.
- Added performance test infrastructure for metrics collection and reporting.
- Added npm scripts for full and quick performance runs.

## [1.3.0] - 2026-04-05

### Fixed
- The chain-continuity verifier no longer crashes on a null or missing payload.
- The hub client no longer crashes on a malformed hub response.

### Added
- Added a property-based fuzz testing suite across six areas of the sync pipeline.
- Added fuzz test infrastructure and generators.
- Added the fuzz-testing dev dependency.
- Added npm scripts for running fuzz tests by tier.

## [1.2.0] - 2026-04-05

### Fixed
- Config parsing now accepts zero as a valid value instead of falling back to a default.
- Config parsing now clamps negative values instead of accepting them.
- Hash verification is now case-insensitive when reading its enable/disable setting.
- Hub client port parsing now handles zero and negative values correctly.
- Snapshot bootstrap no longer recurses infinitely when every source fails.
- Database results no longer return raw BigInt objects.

### Added
- Added a boundary test suite covering config parsing and core protocol limits.

## [1.1.0] - 2026-04-04

### Added
- Added a comprehensive unit test suite covering every module.
- Added a dev dependency for mocking the database driver in tests.

### Changed
- Replaced copied SQL schema files with dynamic schema replication from the live database.
- Renamed a database verification method for clarity.
- The snapshot builder now discovers tables dynamically instead of using a hardcoded list.
- The client now fetches table schemas from the server during bootstrap.

### Added
- Added a REST endpoint returning table schemas for remote clients.

## [1.0.0] - 2026-04-03

### Added
- Initial release.
- Dual-mode architecture: server mode serves data, client mode replicates it.
- Automatic discovery of installed databases via the hub.
- Single-instance support for multiple chains and networks.
- A REST API for status, snapshots, and transparency data.
- A WebSocket API for real-time block and reorg streaming.
- Full snapshot export with compression for bootstrapping new nodes.
- Incremental snapshot export for catching up after downtime.
- Real-time block broadcasting with per-chain subscriptions.
- Hash-chain verification using the indexer's existing per-block hashes.
- Cross-source hash comparison for clients syncing from multiple servers.
- An append-only transparency log for auditability.
- Full-snapshot client bootstrap with hash verification.
- Client catch-up via incremental snapshots and gap detection.
- Client rollback mirroring the indexer's reorg handling.
- Rate limiting on snapshot endpoints.
- WebSocket connection limiting.
- WebSocket backpressure handling for slow subscribers.
- Circuit-breaker database connections with automatic recovery.
- Periodic re-polling of the hub to detect newly installed chains.
- A per-chain database connection pool with independent circuit breakers.
