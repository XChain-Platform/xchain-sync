// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const sinon = require('sinon');

const SERVER_ID = '7';
const CLIENT_MARKER = 'xchain-sync client server_id=' + SERVER_ID;

// A replica database double. `events` records the order of lock, transaction,
// delete and marker calls; `lockHeldElsewhere` stands for another session holding
// the writer lock, and `marker` for the sync_state writer marker the target holds.
function fakeReplicaDb(dbType, initial, opts = {}){
    const rows = Object.assign({}, initial);
    const events = [];
    const state = {
        transaction: false,
        lockHeld: false,
        lockHeldElsewhere: !!opts.lockHeldElsewhere,
        marker: opts.marker === undefined ? CLIENT_MARKER : opts.marker,
        serverId: opts.serverId || SERVER_ID,
    };
    return {
        dbType,
        dbName: opts.dbName || 'btc_mainnet',
        rows,
        state,
        events,
        listExistingTables: sinon.stub().callsFake(async () => new Set(Object.keys(rows))),
        getTableCount: sinon.stub().callsFake(async table => rows[table]),
        beginTransaction: sinon.stub().callsFake(async () => { state.transaction = true; events.push('begin'); }),
        deleteAllRows: sinon.stub().callsFake(async table => {
            rows[table] = 0;
            if(table === 'sync_state') state.marker = null;
            events.push('delete:' + table);
        }),
        commitTransaction: sinon.stub().callsFake(async () => {
            if(!state.transaction) return false;
            state.transaction = false;
            events.push('commit');
            return true;
        }),
        rollbackTransaction: sinon.stub().callsFake(async () => { state.transaction = false; events.push('rollback'); }),
        close: sinon.stub().resolves(),
        getSyncState: sinon.stub().rejects(new Error('getSyncState would create sync_state on a source')),
        readReplicaWriterMarker: sinon.stub().callsFake(async () => ({ marker: state.marker, serverId: state.serverId })),
        writeReplicaWriterMarker: sinon.stub().callsFake(async (key, value) => {
            state.marker = value;
            events.push('marker' + (state.transaction ? ':in-transaction' : ''));
        }),
        writerLockHolder: sinon.stub().callsFake(async () => (state.lockHeldElsewhere ? '42' : null)),
        holdWriterLock: sinon.stub().callsFake(async () => {
            if(state.lockHeldElsewhere) return false;
            state.lockHeld = true;
            events.push('lock');
            return true;
        }),
        releaseWriterLock: sinon.stub().callsFake(async () => {
            if(state.lockHeld) events.push('unlock');
            state.lockHeld = false;
        }),
        getLastBlock: async () => rows.blocks > 0 ? 100 : null,
    };
}

module.exports = { fakeReplicaDb, CLIENT_MARKER, SERVER_ID };
