// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const WebSocket      = require('ws');
const ClientSync     = require('../../../src/client/sync');
const ClientApplier  = require('../../../src/client/applier');
const ClientRollback = require('../../../src/client/rollback');
const HashVerifier   = require('../../../src/client/hash_verifier');
const testDb         = require('./testDb');

class ClientProcess {

    constructor(replicaDb, serverUrl, chain, network, opts = {}) {
        this.replicaDb = replicaDb;
        this.serverUrl = serverUrl;
        this.chain     = chain || 'bitcoin';
        this.network   = network || 'mainnet';

        this.config = {
            SYNC_SOURCES: opts.syncSources || serverUrl,
            VERIFY_HASHES: opts.verifyHashes !== undefined ? opts.verifyHashes : false,
            // Production defaults VERIFY_RECOMPUTE on; the e2e tier runs it too
            // now that fixtures commit REAL computed hashes (a fabricated hash
            // would halt every client here). Tests that deliberately apply
            // hash-inconsistent data can pass { verifyRecompute: false }.
            VERIFY_RECOMPUTE: opts.verifyRecompute !== undefined ? opts.verifyRecompute : true,
            CLIENT_RECONNECT_DELAY: opts.reconnectDelay || 500,
            HASH_CONFIRM_TIMEOUT: opts.hashConfirmTimeout || 2000,
            // Bootstrap retry bounds. Production sources these from config.js
            // (clamped defaults); the e2e builds config by hand, so without them
            // ClientSync reads `undefined` -> `round >= undefined` never exits and
            // the backoff is `baseMs * 2^round` = NaN, so a failed bootstrap spins
            // an unbounded retry loop that OOM-crashes the whole run. Fast, finite
            // test defaults make a genuine bootstrap failure fail quickly instead.
            BOOTSTRAP_MAX_RETRIES: opts.bootstrapMaxRetries !== undefined ? opts.bootstrapMaxRetries : 2,
            BOOTSTRAP_RETRY_BASE_MS: opts.bootstrapRetryBaseMs !== undefined ? opts.bootstrapRetryBaseMs : 25,
            BOOTSTRAP_RETRY_MAX_MS: opts.bootstrapRetryMaxMs !== undefined ? opts.bootstrapRetryMaxMs : 100
        };

        this.applier    = new ClientApplier(replicaDb, testDb.util);
        this.rollbacker = new ClientRollback(replicaDb, testDb.util, undefined, 'regtest');
        this.verifier   = new HashVerifier();
        this.sync       = new ClientSync(
            this.chain, this.network, replicaDb,
            this.applier, this.rollbacker, this.verifier,
            this.config, testDb.util
        );

        // Observability seam for tests that would otherwise sleep a guessed
        // duration. Counts WS events this client has FINISHED handling, per type,
        // so a test can wait for "the client has actually decided about N server
        // events" instead of "2 seconds have passed" - which proves nothing when
        // the live connection never came up. The counter is bumped in a finally,
        // after the real handler settles, so it can never run ahead of the
        // decision it stands for, and a handler that throws (the WS chain logs
        // and continues) still counts as handled. ClientSync's serialized event
        // chain calls this.handleEvent, so an own-property override on the
        // instance wraps it without touching the production class.
        this.eventsHandled = { block: 0, status: 0, reorg: 0, total: 0 };
        let handleEvent = this.sync.handleEvent.bind(this.sync);
        this.sync.handleEvent = async (event, sourceIndex) => {
            try {
                return await handleEvent(event, sourceIndex);
            } finally {
                let type = event && event.type;
                if (this.eventsHandled[type] !== undefined) this.eventsHandled[type]++;
                this.eventsHandled.total++;
            }
        };
    }

    // Bootstrap from server snapshot (blocking)
    async bootstrap() {
        await this.sync.bootstrapFromSnapshot();
        this.sync.lastAppliedBlock = await this.replicaDb.getLastBlock();
        if (this.sync.lastAppliedBlock !== null) {
            this.sync.lastHashes = await this.replicaDb.getBlockHashRow(this.sync.lastAppliedBlock);
        }
    }

    // Start live WebSocket sync. Mirror ClientSync.start():
    //  - `running` must be true or scheduleReconnect() bails out (if(!this.running)
    //    return), which would silently disable reconnect-after-disconnect (the very
    //    behavior the recovery tests exercise).
    //  - lastAppliedBlock must be initialized from the replica DB when resuming
    //    without a fresh bootstrap. Gap detection in handleEvent/handleBlock guards
    //    on `lastAppliedBlock !== null`; a resumed client whose replica already holds
    //    blocks but whose cursor is still null never detects the gap and can't catch
    //    up (ClientSync.start() does this init before connecting; connectLive must
    //    too). Skip when a preceding bootstrap() already set it.
    async connectLive() {
        // Honor a durable halt, like production ClientSync.start() does: a
        // fresh client session over a halted replica must come up halted, not
        // sail past the recorded divergence.
        if (typeof this.replicaDb.getActiveHalt === 'function') {
            let prior = await this.replicaDb.getActiveHalt(this.sync.dbType);
            if (prior && !this.sync._halted) {
                this.sync._halted = {
                    blockIndex: Number(prior.block_index),
                    reason: prior.reason,
                    mismatches: [], sources: [],
                    at: prior.created_at || new Date().toISOString()
                };
            }
        }
        if (this.sync.lastAppliedBlock === null) {
            this.sync.lastAppliedBlock = await this.replicaDb.getLastBlock();
            if (this.sync.lastAppliedBlock !== null) {
                this.sync.lastHashes = await this.replicaDb.getBlockHashRow(this.sync.lastAppliedBlock);
            }
        }
        this.sync.running = true;
        this.sync.connectWebSockets();
    }

    async start() {
        await this.bootstrap();
        await this.connectLive();
    }

    // Stop all WebSocket connections and drain ClientSync's tracked work:
    // _inFlightWork, _catchUpInFlight, _tailVerify, _applyLock, _wsEventChain
    // and _startupWork. Await this wherever the same replica DB is reused.
    async stop() {
        await this.sync.stop();
        if (this.sync._catchUpInFlight) {
            try { await this.sync._catchUpInFlight; } catch (e) {}
        }
        // Acquiring the apply lock guarantees any in-flight apply finished.
        await this.sync.withApplyLock(() => {});
    }

    // Wait until every event the server has already sent is received and handled.
    // The socket is ordered, so the pong arrives after all of them; the chain read
    // then covers their handlers, a reorg rollback included.
    async drainEvents() {
        let ws = this.sync.wsConns[0];
        await new Promise((resolve, reject) => {
            ws.once('pong', resolve);
            ws.once('close', () => reject(new Error('socket closed while draining events')));
            ws.ping();
        });
        await this.sync._wsEventChain;
    }

    getLastAppliedBlock() {
        return this.sync.lastAppliedBlock;
    }

    // Count of WS events fully handled, for one type or across all types.
    getEventsHandled(type) {
        return type ? (this.eventsHandled[type] || 0) : this.eventsHandled.total;
    }

    // True only while the live socket to this source is OPEN. A severed link
    // leaves the closed socket in place until the reconnect timer swaps in a
    // CONNECTING one, so neither state reads as connected.
    isConnected(sourceIndex = 0) {
        let ws = this.sync.wsConns[sourceIndex];
        return !!ws && ws.readyState === WebSocket.OPEN;
    }

    async incrementalCatchUp(sinceBlock) {
        await this.sync.incrementalCatchUp(sinceBlock);
        this.sync.lastAppliedBlock = await this.replicaDb.getLastBlock();
        if (this.sync.lastAppliedBlock !== null) {
            this.sync.lastHashes = await this.replicaDb.getBlockHashRow(this.sync.lastAppliedBlock);
        }
    }
}

module.exports = ClientProcess;
