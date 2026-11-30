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
 * The sync_meta table, where the source transparency log records the three
 * block hashes of every block it broadcasts, and the replica's durable
 * sync_state key/value markers kept beside it.
 *
 * A Database mixin: every method below is installed on Database.prototype by
 * db/index.js, so `this` is the Database instance and call sites are unchanged.
 *
 ********************************************************************/



const util = require('node:util');
const { getLogger } = require('../observability');
const logger = getLogger();
module.exports = {

    // Durable client state is reconciled through the dated migration on demand.
    // A strict failure leaves the table unmarked so the next call can retry.
    async ensureSyncStateTable(opts){
        if(this._syncStateReady) return;
        await this.runSqlMigrationStatement(
            '2026-10-19-sync-state.sql', 'sync-state', undefined,
            (opts && opts.rethrow) ? { rethrow: true } : undefined
        );
        this._syncStateReady = true;
    },

    // Read a durable client marker: the stored string, or null if absent. Fail-soft by
    // default (an unreachable table also reads null, and the caller falls back to its
    // in-memory default); opts.rethrow logs and THROWS a CREATE or SELECT fault instead.
    async getSyncState(key, opts){
        let strict = !!(opts && opts.rethrow);
        try {
            await this.ensureSyncStateTable(strict ? { rethrow: true } : undefined);
            let rows = await this.doQuery("SELECT state_value FROM sync_state WHERE state_key=? LIMIT 1", [key],
                                          null, strict ? { rethrow: true } : undefined);
            return (rows && rows.length) ? rows[0].state_value : null;
        } catch(e){
            logger.error(util.format('getSyncState(' + key + ') failed (' + (strict ? 'rethrowing' : 'treating as unset') + '):', e));
            if(strict) throw e;
            return null;
        }
    },

    // Write a durable client marker (upsert). Fail-soft by default, so a failure cannot
    // abort a bootstrap/catch-up; opts.rethrow logs and THROWS a CREATE or upsert fault.
    async setSyncState(key, value, opts){
        let strict = !!(opts && opts.rethrow);
        try {
            await this.ensureSyncStateTable(strict ? { rethrow: true } : undefined);
            await this.doQuery(
                "INSERT INTO sync_state (state_key, state_value) VALUES (?, ?) " +
                "ON DUPLICATE KEY UPDATE state_value=VALUES(state_value), updated_at=CURRENT_TIMESTAMP",
                [key, value == null ? null : String(value)], null, strict ? { rethrow: true } : undefined
            );
            return true;
        } catch(e){
            logger.error(util.format('setSyncState(' + key + ') failed (' + (strict ? 'rethrowing' : 'continuing') + '):', e));
            if(strict) throw e;
            return false;
        }
    },

    // Delete a durable client marker. Fail-soft: a persistence failure is logged,
    // never thrown, so it cannot abort a bootstrap/catch-up.
    async deleteSyncState(key){
        try {
            await this.ensureSyncStateTable();
            await this.doQuery("DELETE FROM sync_state WHERE state_key=?", [key]);
            return true;
        } catch(e){
            logger.error(util.format('deleteSyncState(' + key + ') failed (continuing):', e));
            return false;
        }
    },

    // --- Transparency log leaves (sync_meta) ---------------------------------
    // The source transparency log's per-block rows. Plain doQuery throughout: the
    // log runs from the poll loop, where a transaction would contend with other
    // writers, and each step is idempotent on retry.

    // Record one block's three hashes. INSERT IGNORE on the UNIQUE block_index,
    // so a block already recorded keeps the hashes it was broadcast with.
    async recordSyncMetaHashes(block_index, block_time, ledger_hash, actions_hash, contract_hash){
        let query = `INSERT IGNORE INTO sync_meta
            (block_index, block_time, ledger_hash, actions_hash, contract_hash)
            VALUES (?, ?, ?, ?, ?)`;
        return await this.doQuery(query, [block_index, block_time, ledger_hash, actions_hash, contract_hash]);
    },

    // Delete every recorded block at or below a committed epoch boundary.
    async deleteSyncMetaThrough(boundary){
        return await this.doQuery(
            "DELETE FROM sync_meta WHERE block_index <= ?", [boundary]
        );
    },

    // The Merkle leaves of one block range, in block order.
    async findSyncMetaLeaves(startBlock, endBlock, conn){
        return await this.doQuery(
            `SELECT block_index, ledger_hash, actions_hash, contract_hash
             FROM sync_meta
             WHERE block_index >= ? AND block_index <= ?
             ORDER BY block_index ASC`,
            [startBlock, endBlock],
            conn
        );
    },

    async findSyncMetaRange(startBlock, endBlock, limit){
        return await this.doQuery(
            `SELECT block_index, block_time, ledger_hash, actions_hash, contract_hash, logged_at
             FROM sync_meta
             WHERE block_index >= ? AND block_index <= ?
             ORDER BY block_index ASC
             LIMIT ?`,
            [startBlock, endBlock, limit]
        );
    },

    async deleteSyncMetaRange(startBlock, endBlock){
        return await this.doQuery(
            "DELETE FROM sync_meta WHERE block_index >= ? AND block_index <= ?",
            [startBlock, endBlock]
        );
    },

    async findMerkleEpochRoots(epochs){
        if(!epochs || epochs.length === 0) return [];
        return await this.doQuery(
            `SELECT epoch, merkle_root
             FROM merkle_epochs
             WHERE epoch IN (` + epochs.map(() => '?').join(', ') + `)`,
            epochs
        );
    },

    // Decoder content hashes for one block range, in block order.
    async findBlockHashesBetween(startBlock, endBlock, conn){
        return await this.doQuery(
            `SELECT b.block_index, t.hash AS hash
             FROM blocks b
             LEFT JOIN index_transactions t ON (t.id=b.block_hash_id)
             WHERE b.block_index >= ? AND b.block_index <= ?
             ORDER BY b.block_index ASC`,
            [startBlock, endBlock],
            conn
        );
    },

    // Delete every recorded block at or above an orphaned height.
    async deleteSyncMetaFrom(block_index){
        return await this.doQuery("DELETE FROM sync_meta WHERE block_index >= ?", [block_index]);
    },

    // The highest recorded block, one row carrying `tip`.
    async getSyncMetaTip(conn){
        return await this.doQuery("SELECT MAX(block_index) AS tip FROM sync_meta", null, conn);
    },

    // The three hashes recorded for one height, at most one row.
    async getRecordedBlockHashes(height){
        return await this.doQuery(
            "SELECT ledger_hash, actions_hash, contract_hash FROM sync_meta WHERE block_index=? LIMIT 1", [height]
        );
    },

    // The lowest and highest recorded block, one row carrying `lo` and `hi`.
    async getSyncMetaBounds(){
        return await this.doQuery(
            "SELECT MIN(block_index) AS lo, MAX(block_index) AS hi FROM sync_meta"
        );
    },

    // Source blocks strictly between two heights that have no recorded row.
    async findUnrecordedBlocksBetween(lo, hi){
        return await this.doQuery(
            `SELECT b.block_index AS block_index
             FROM blocks b
             LEFT JOIN sync_meta s ON s.block_index = b.block_index
             WHERE b.block_index > ? AND b.block_index < ? AND s.block_index IS NULL
             ORDER BY b.block_index ASC`,
            [lo, hi]
        );
    },

    // How many blocks are recorded, one row carrying `total`.
    async countSyncMetaRows(){
        return await this.doQuery("SELECT COUNT(*) as total FROM sync_meta");
    },

    // One page of recorded blocks, newest first.
    async findSyncMetaPage(limit, offset){
        let query = `SELECT block_index, block_time, ledger_hash, actions_hash, contract_hash, logged_at
            FROM sync_meta
            ORDER BY block_index DESC
            LIMIT ? OFFSET ?`;
        return await this.doQuery(query, [limit, offset]);
    },

    // The lowest indexer REORG marker id stamped at or after the newest recorded
    // block, or null. Strict, so a failed read is never taken for "no marker". Both
    // DATETIME stamps are written by UTC-pinned sessions and compare column to column.
    async findReorgMarkerSinceLastRecord(){
        let rows = await this.doQueryStrict(
            `SELECT MIN(e.id) AS id FROM events e
             WHERE e.code = 'REORG' AND e.time >= (SELECT MAX(m.logged_at) FROM sync_meta m)`, []
        );
        return (rows && rows.length && rows[0].id != null) ? Number(rows[0].id) : null;
    },

};
