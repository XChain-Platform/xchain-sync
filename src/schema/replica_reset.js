/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 ********************************************************************/

'use strict';

const crypto = require('node:crypto');
const lifecycle = require('../table_lifecycle');
const replicatedTables = require('./replicated_tables');
const { orderSnapshotTables } = require('../server/snapshot_builder');

const CONTROL_TABLES = Object.freeze(['sync_halt', 'sync_state']);

// The sync_state row a sync client writes on the replica it maintains. Its value
// names the server_id of the MariaDB it was written on, so a copy carried to another
// server by binlog replication or a dump no longer matches there.
const WRITER_MARKER_KEY = 'replica_writer';
const WRITER_LOCK_PREFIX = 'xchain-sync:writer:';
const LOCK_NAME_LIMIT = 64;
// Well inside the 8-hour wait_timeout default that would end an idle lock session.
const WRITER_LOCK_KEEPALIVE_MS = 60000;

function writerMarkerValue(serverId){
    return 'xchain-sync client server_id=' + serverId;
}

// Advisory lock names are server-wide and at most 64 characters, so the name
// carries the database and a long one is folded to a digest of it.
function writerLockName(dbName){
    const name = WRITER_LOCK_PREFIX + dbName;
    if(name.length <= LOCK_NAME_LIMIT) return name;
    const digest = crypto.createHash('sha256').update(String(dbName)).digest('hex');
    return WRITER_LOCK_PREFIX + digest.slice(0, LOCK_NAME_LIMIT - WRITER_LOCK_PREFIX.length);
}

// These are the tables a follower can populate or clear while applying source
// data. Local operator state, hub mirrors and the migration ledger are excluded.
function resettableTableNames(dbType){
    let tables;
    if(dbType === 'decoder'){
        tables = replicatedTables.getReplicatedTables('decoder');
    } else {
        tables = lifecycle.tablesWhere(row =>
            row.replication.startsWith('stream:') ||
            row.replication === 'snapshot' ||
            row.replication === 'follower-derived');
        // Full snapshot replacement clears this local transparency audit table
        // even though the source never streams it.
        tables.push('merkle_reorgs');
    }
    return [...new Set(tables.concat(CONTROL_TABLES))];
}

function existingResetTables(dbType, existing){
    const allowed = new Set(resettableTableNames(dbType));
    return orderSnapshotTables([...existing].filter(table => allowed.has(table)));
}

async function countTables(db, tables){
    const counts = [];
    for(const table of tables)
        counts.push({ table, count: await db.getTableCount(table) });
    return counts;
}

async function replicaRowCounts(db){
    const existing = await db.listExistingTables();
    return countTables(db, existingResetTables(db.dbType, existing));
}

// A source database never carries the marker, and neither does a replica that
// another writer maintains, so either one is refused before anything is deleted.
async function writerMarkerCheck(db, existing){
    if(!existing.has('sync_state'))
        return { refusal: db.dbName + ' has no sync_state table, so no sync client wrote it; it may be a source database' };
    const { marker, serverId } = await db.readReplicaWriterMarker(WRITER_MARKER_KEY);
    const expected = writerMarkerValue(serverId);
    if(marker === expected) return { refusal: null, marker: expected };
    const found = marker === null ? ' carries no sync client writer marker' : ' carries a writer marker from another server';
    return { refusal: db.dbName + found + '; it may be a source database or a replica another writer maintains.' +
        ' Start this sync version in client mode against it once, stop it, then retry' };
}

function lockHeldRefusal(db){
    return 'a sync process holds the replica writer lock for ' + db.dbName + '; stop the sync service first';
}

// Counts plus the reason --yes would refuse, from reads alone: no lock is taken.
async function inspectReplica(db){
    const existing = await db.listExistingTables();
    const counts = await countTables(db, existingResetTables(db.dbType, existing));
    const check = await writerMarkerCheck(db, existing);
    let refusal = check.refusal;
    if(!refusal && (await db.writerLockHolder(writerLockName(db.dbName))) !== null)
        refusal = lockHeldRefusal(db);
    return { counts, refusal, marker: check.marker || null };
}

async function clearReplicaTables(db, inspected){
    await db.beginTransaction();
    try {
        // Match full snapshot replacement: children are deleted before parents.
        for(let i = inspected.counts.length - 1; i >= 0; i--)
            await db.deleteAllRows(inspected.counts[i].table);
        // The sync_state delete takes the marker with it; it goes back in the same
        // transaction so a rerun still recognises this replica.
        await db.writeReplicaWriterMarker(WRITER_MARKER_KEY, inspected.marker);
        if((await db.commitTransaction()) === false)
            throw new Error('replica reset: no open transaction at commit; nothing was committed');
    } catch(error){
        await db.rollbackTransaction();
        throw error;
    }
}

// Every target's writer lock is taken before the first delete and held until the
// last commit, so a sync client that starts meanwhile refuses its database, and one
// that took a lock first refuses the whole run while nothing is deleted.
async function resetInspectedReplicas(targets){
    for(const { inspected } of targets)
        if(inspected.refusal) throw new Error('replica reset refused; nothing was deleted: ' + inspected.refusal);
    try {
        for(const { db } of targets){
            if(!(await db.holdWriterLock(writerLockName(db.dbName), WRITER_LOCK_KEEPALIVE_MS)))
                throw new Error('replica reset refused; nothing was deleted: ' + lockHeldRefusal(db));
        }
        for(const { db, inspected } of targets)
            await clearReplicaTables(db, inspected);
    } finally {
        for(const { db } of targets) await db.releaseWriterLock();
    }
}

async function resetReplicaDatabase(db, options = {}){
    const inspected = await inspectReplica(db);
    if(!options.yes) return { counts: inspected.counts, refusal: inspected.refusal, deleted: false };
    await resetInspectedReplicas([{ db, inspected }]);
    return { counts: inspected.counts, refusal: null, deleted: true };
}

module.exports = {
    CONTROL_TABLES,
    WRITER_MARKER_KEY,
    WRITER_LOCK_KEEPALIVE_MS,
    writerMarkerValue,
    writerLockName,
    resettableTableNames,
    existingResetTables,
    replicaRowCounts,
    inspectReplica,
    resetInspectedReplicas,
    resetReplicaDatabase,
};
