<!-- SPDX-License-Identifier: AGPL-3.0-or-later -->
<!-- Copyright © 2025-2026 Dankest, LLC -->

# XChain Sync

<p align="center">
  <img src="https://img.shields.io/badge/version-1.0.2-blue" alt="Version">
  <img src="https://img.shields.io/badge/tests-4%2C584%2B%20passing-brightgreen" alt="Tests">
  <img src="https://img.shields.io/badge/node-%3E%3D22-green" alt="Node">
  <img src="https://img.shields.io/badge/license-AGPL--3.0--or--later-blue" alt="License">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/coverage-unit%20%7C%20integration%20%7C%20e2e%20%7C%20boundary%20%7C%20security%20%7C%20fuzz%20%7C%20chaos%20%7C%20mutation%20%7C%20regression%20%7C%20performance%20%7C%20smoke-brightgreen" alt="Coverage">
</p>

Database replication service for the XChain Platform. Syncs indexer and decoder databases to validators and other consumers via REST snapshots and real-time WebSocket streaming, enabling lightweight validators that don't need to run full decoder+indexer stacks.

> **Breaking API change (2026-05):** REST and WebSocket paths now carry a `/:dbType/` segment (`indexer` or `decoder`). For example: `/status/indexer/bitcoin/mainnet`, `WS /subscribe/decoder/bitcoin/testnet`. The chain segment is the chain NAME (`bitcoin`, `litecoin`, `dogecoin`), not a ticker; a ticker answers `404 NOT_FOUND`. The bare `/status` endpoint now returns a nested `{coin: {network: {dbType: {...}}}}` structure. Clients must update their URLs. Transparency endpoints return HTTP 400 for `dbType=decoder` (decoder has no transparency log by design).

## Features

- **Dual mode**: server mode serves data from authoritative indexer and decoder databases; client mode replicates both into local MariaDB instances
- **Multi-chain single instance**: discovers all installed chains/networks via the hub and serves them from one process on one port
- **Hub auto-discovery**: calls xchain-hub `getallconfigs` at startup; re-polls every 5 minutes to detect newly installed chains
- **Dual DB type support**: syncs both the indexer DB (full ledger) and decoder DB (8 of 11 tables; `mempool_transactions`, `dispenser_extension_undo` and `block_tx_index_end` excluded by design) behind a `/:dbType/` path segment
- **Schema auto-replication**: client fetches DDL from the server before data, creating tables in the replica with DDL whitelisted to `CREATE TABLE` only
- **Full snapshot export**: compressed, streamed JSON database dumps for bootstrapping new validators
- **Incremental snapshots**: delta exports since any block height for catch-up after downtime
- **Real-time WebSocket streaming**: per-chain/network/dbType subscriptions for new blocks and reorg events
- **Hash chain verification**: per-block chained SHA-256 hashes (ledger, actions, contracts for indexer; block_hash for decoder) validated on apply
- **Cross-source comparison**: clients can sync from 2+ independent servers and hold blocks until all sources confirm identical hashes
- **Transparency log**: append-only per-block hash record with SHA-256 Merkle epoch roots and inclusion proofs (indexer only)
- **SPV state-commitment recompute**: apply-time rebuild of per-block light-client roots (`state_tree_roots`/`state_tree_nodes`) that halts on divergence from the source (indexer only, opt-out via `VERIFY_STATE_COMMITMENT=false`)
- **Checkpoint-quorum anchor**: optional federation anchor that fetches the server's quorum-signed checkpoint, verifies it against a pinned validator set, and asserts the committed state root matches the replica's own recomputed value (indexer only; on by default for testnet, off for mainnet until its launch validator set is pinned and for regtest; `VERIFY_CHECKPOINT_QUORUM=true` or `=false` overrides every chain and network)
- **Rate limiting**: configurable per-IP limits on snapshot downloads and WebSocket connections
- **Reorg propagation**: detects chain reorganizations from the source database and broadcasts rollback events to all subscribers, then rolls back the replica
- **Automatic catch-up**: clients detect block gaps on reconnect and self-heal via incremental REST snapshots
- **Circuit-breaker DB connections**: automatic failure detection and recovery with configurable thresholds
- **Input validation**: SQL identifier sanitization, DDL whitelisting, WebSocket event schema validation
- **1850+ tests**: unit, integration, e2e, boundary, security, fuzz, chaos, mutation, regression, performance, smoke

## Documentation

Full xchain-sync documentation is available in the [xchain-documentation](https://github.com/XChain-Platform/xchain-documentation/tree/master/components/sync) repository:

| Document | Description |
|---|---|
| [README](https://github.com/XChain-Platform/xchain-documentation/blob/master/components/sync/README.md) | Overview, installation, quick start, scripts, dependencies |
| [Architecture](https://github.com/XChain-Platform/xchain-documentation/blob/master/components/sync/architecture.md) | Data pipeline position, dual-mode design, internal components, sync algorithms |
| [Configuration](https://github.com/XChain-Platform/xchain-documentation/blob/master/components/sync/configuration.md) | Environment variables, hub discovery, database naming |
| [Operations](https://github.com/XChain-Platform/xchain-documentation/blob/master/components/sync/operations.md) | Running, Docker, resilience, troubleshooting |
| [API Reference](https://github.com/XChain-Platform/xchain-documentation/blob/master/components/sync/api.md) | REST snapshot/status/schema endpoints and the WebSocket streaming protocol |

## Quick Start

```bash
git clone https://github.com/XChain-Platform/xchain-sync.git
cd xchain-sync
npm install
```

Create a `.env` file:

```env
SYNC_MODE=server
SYNC_API_PORT=3006

# Allowed CORS origin (defaults to disabled when unset)
# CORS_ORIGIN=https://your-dashboard.example.com

HUB_API_HOST=localhost
HUB_PORT=10000

# Max time (ms) to wait for the hub at startup before exiting non-zero.
# Defaults to 300000 (5 min). Raise it for environments that intentionally
# bring the hub up after sync.
# MAX_HUB_WAIT_MS=300000
```

In server mode, database credentials are discovered automatically from the hub. No database environment variables are needed. The service calls `getallconfigs` on the hub and connects to every installed indexer database.

For client mode:

```env
SYNC_MODE=client
SYNC_API_PORT=3006

SYNC_SOURCES=http://sync1.example.com:3006,http://sync2.example.com:3006
VERIFY_HASHES=true

# Allowed CORS origin (defaults to disabled when unset)
# CORS_ORIGIN=https://your-dashboard.example.com

REPLICA_DB_HOST=127.0.0.1
REPLICA_DB_PORT=3306
REPLICA_DB_USER=xchain_sync
REPLICA_DB_PASS=your_password

HUB_API_HOST=localhost
HUB_PORT=10000

# Max time (ms) to wait for the hub at startup before exiting non-zero.
# Defaults to 300000 (5 min). Raise it for environments that intentionally
# bring the hub up after sync.
# MAX_HUB_WAIT_MS=300000
```

Per-chain subscribe mode (client, indexer replicas only): `SYNC_MODE_<CHAIN>=infra-only`
(e.g. `SYNC_MODE_DOGECOIN=infra-only`) subscribes with `?sync_mode=infra-only`, and the
source then filters that chain's live blocks down to the infrastructure tables (stakes,
delegations, validator_rewards, prices, reward_claims, the index tables, actions,
their sparse repair journals, and the blocks/sync_meta durable tip markers). The tip
markers let a restarted mirror resume after its last live block instead of replaying rows
it already applied. A source upgrade is required; re-bootstrap a mirror once if its stored
tip already trails rows received from the live stream. Such a replica is deliberately
incomplete, so it cannot run the apply-time verification gates
(`VERIFY_RECOMPUTE`, `VERIFY_STATE_HASH`, `VERIFY_STATE_COMMITMENT`, all default on):
the client refuses to start in that combination and names the gates to set to `false`
explicitly. Turning them off is DECLARED UNSAFE for any consensus-relevant replica; use
infra-only only for a throwaway infrastructure mirror whose state nothing downstream
trusts. Unset the variable for a full (verified) replica.

Verified tip (client, indexer replicas with `VERIFY_RECOMPUTE` on): the replica keeps
the highest block whose own rows reproduced its committed hashes in `sync_state`
(`verified_tip:indexer`). Before it advances (at startup, on each catch-up pass, after a
catch-up range or a from-height bootstrap window applies, and before a live block) it
recomputes every committed block above that marker, plus the stored tip's `state_hash`
when `VERIFY_STATE_HASH` is on, and halts on the first block that fails. The walk runs
in windows of `VERIFY_RANGE_BATCH` blocks (default `500`), writing the marker after
each window, so a long catch-up holds one block in memory at a time and a restart
resumes from the last finished window. A replica with no marker (first start on this
version) recomputes its stored tip block and records the marker from there; no schema
change is involved, since `sync_state` is created on demand.

```env
# VERIFY_RANGE_BATCH=500
```

Start the service:

```bash
npm run api
```

To reset replica data after an upstream indexer or decoder is rebuilt, stop the
sync service and run `npm run reset-replica -- --network <name> --chain <BTC|LTC|DOGE|all>`.
The command defaults to all chains and prints per-table row counts without changing
the databases; add `--yes` to clear the selected replica tables and resume state in
one transaction per database. It uses the configured replica credentials and never
selects databases belonging to another network. `--yes` refuses, with nothing
deleted on any selected database, when a target carries no writer marker from a
sync client of this version on that server (a source database, or a replica another
writer maintains), or while a sync client holds the replica's writer lock. A replica
needs one start of this version's sync client before `--yes` accepts it, and a
server-mode sync serving the replica should be stopped as well, since it takes no lock.

## Scripts

| Command | Description |
|---|---|
| `npm run api` | Start the sync service |
| `npm run reset-replica -- --network <name> [--chain <BTC\|LTC\|DOGE\|all>] [--yes]` | Preview or confirm a network-scoped replica reset |
| `bin/run-db-tiers.sh` | Run the DB-backed tiers against a throwaway MariaDB it starts and drops |
| `npm test` | Run unit tests (4,040 tests) |
| `npm run ci` | Unit tests plus the security tier, exits on completion |
| `npm run coverage` | Unit tests under `c8` coverage instrumentation |
| `npm run test:boundary` | Boundary condition tests (consensus constants, 7 tests) |
| `npm run test:regression` | Unit tests tagged `@regression` (1,375 tests) |
| `npm run test:smoke` | Smoke tests (server + client startup, config loading, 17 tests) |
| `npm run test:integration` | Integration tests (requires MariaDB + running indexer, 147 tests) |
| `npm run test:e2e` | End-to-end tests (full server/client lifecycle, 77 tests) |
| `npm run test:security` | Security tests (validation, injection, auth, 161 tests) |
| `npm run test:fuzz` | Fuzz tests (property-based via fast-check, 56 tests) |
| `npm run test:fuzz:tier1` | Tier 1 fuzz (client applier, hash verifier, 25 tests) |
| `npm run test:fuzz:tier2` | Tier 2 fuzz (rollback, server poller, hub client, 24 tests) |
| `npm run test:fuzz:tier3` | Tier 3 fuzz (config parsing, 7 tests) |
| `npm run test:fuzz:quick` | Quick fuzz (100 iterations, 56 tests) |
| `npm run test:chaos` | Chaos engineering tests (DB failures, network partitions, 41 tests) |
| `npm run test:perf` | Performance tests (throughput, snapshots, scaling, 38 tests) |
| `npm run test:perf:quick` | Quick perf (50 blocks, 38 tests) |
| `npm run test:mutate` | Mutation tests (Stryker) |
| `npm run test:mutate:quick` | Quick mutation tests |
| `npm run test:mutate:check` | Incremental mutation tests |

### Running the DB-backed tiers

The unit tier runs anywhere. The integration and e2e tiers need a MariaDB, the
canonical **indexer and decoder schemas** from their sibling repositories, and five
environment variables. `bin/run-db-tiers.sh` supplies all of it: it starts a
throwaway tmpfs-backed MariaDB, resolves the siblings, runs the tier and drops the
container again.

```bash
bin/run-db-tiers.sh                    # integration tier
bin/run-db-tiers.sh integration e2e    # both
bin/run-db-tiers.sh -- test/integration/replication-insert-shape.test.js
```

When both siblings resolve it also sets `XCHAIN_REQUIRE_SIBLINGS=1`, which is what
stops the cross-repo drift guards reporting green by **skipping**: several of them are
no-ops without a sibling checkout. Needs Docker; `DB_PORT` moves the host port off the
default 23316.

## Test Suite

| Type | Tests | Description |
|---|---|---|
| Unit - Core | ~1,236 | `SyncService.test.js`, `ServerPoller.test.js`, `BlockBroadcaster.test.js`, `ClientSync.test.js`, `ClientApplier.test.js`, `ClientRollback.test.js`, `HashVerifier.test.js`, `HubClient.test.js`, `TransparencyLog.test.js`, `SnapshotBuilder.test.js`, `config.test.js`, `utility.test.js` |
| Boundary | ~171 | Block index limits, poll limits, config parsing, reorg detection, WebSocket limits, hash continuity, transparency pagination, batch insert, rollback scope, circuit breaker, source arrays, consensus constants |
| Security | ~140 | Input validation, SQL injection, DDL whitelisting, API auth, WebSocket auth, client sync safety, applier safety |
| Regression | ~4 | Curated consensus-constants regression suite |
| Smoke | ~17 | Server + client startup, config loading, liveness |
| Fuzz | ~55 | Property-based testing via fast-check: client applier, hash verifier, rollback, server poller, hub client, config |
| Chaos | 38 | Source DB resilience, replica DB resilience, sync resilience, network partitions |
| Integration | ~96 | Server polling, REST API, WebSocket streaming, client bootstrap, live sync, rollback, transparency log, lifecycle |
| E2E | ~63 | Full lifecycle, delta sync, multi-chain, reorg propagation, API endpoints |
| Performance | 8 suites | Payload throughput, snapshot performance, bootstrap apply, subscriber scaling, sustained sync, incremental catchup, rollback performance, bootstrap stampede |
| **Total** | **~1,850+** | |

---

**Copyright &copy; 2025-2026 Dankest, LLC**

**Based on XChain Platform by Dankest, LLC &ndash; https://dankest.llc**

Licensed under the **GNU Affero General Public License v3.0** (AGPL-3.0-or-later)
with a commercial license available for proprietary use.

You may use, modify, and distribute this material under the terms of the License.
See [LICENSE](./LICENSE.md) and [NOTICE](./NOTICE.md) for full terms.
See the [licensing overview](https://docs.xchain.io/legal/LICENSING.html).
