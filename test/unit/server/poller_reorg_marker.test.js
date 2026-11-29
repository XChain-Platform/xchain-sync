// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('assert');
const sinon = require('sinon');
const ServerPoller = require('../../../src/server/poller');

function hashRow(blockIndex){
    return {
        block_index: blockIndex,
        block_time: blockIndex,
        ledger_hash: 'ledger',
        actions_hash: 'actions',
        contract_hash: 'contract'
    };
}

// Mirrors findReorgMarkerSinceLastRecord: MIN(id) of REORG rows whose DATETIME stamp
// is at or after the newest sync_meta logged_at; canonical DATETIME strings sort as text.
function firstMarkerSince(rows, lastLoggedAt){
    if(lastLoggedAt === null) return null;
    const ids = rows.filter(row => row.code === 'REORG' && row.time >= lastLoggedAt)
        .map(row => Number(row.id));
    return ids.length === 0 ? null : Math.min(...ids);
}

function createPoller(markers, storedCursor = null, lastLoggedAt){
    let eventRows;
    let syncState = storedCursor;
    const setMarkers = rows => {
        eventRows = rows.map(row => ({ code: 'REORG', ...row }));
    };
    setMarkers(markers);
    const db = {
        getLastBlock: sinon.stub().resolves(100),
        getBlockHashRow: sinon.stub().callsFake(async blockIndex => hashRow(blockIndex)),
        getMaxRowId: sinon.stub().callsFake(async () => eventRows.length === 0 ? null :
            Math.max(...eventRows.map(row => Number(row.id)))),
        getContentIdWindowRows: sinon.stub().callsFake(async (table, fromId, toId) =>
            eventRows.filter(row => Number(row.id) > fromId && Number(row.id) <= toId)),
        getSyncState: sinon.stub().callsFake(async () => syncState),
        setSyncState: sinon.stub().callsFake(async (key, value) => {
            syncState = String(value);
            return true;
        })
    };
    if(lastLoggedAt !== undefined)
        db.findReorgMarkerSinceLastRecord = sinon.stub().callsFake(async () =>
            firstMarkerSince(eventRows, lastLoggedAt));
    const broadcaster = {
        broadcast: sinon.stub(),
        updateStatus: sinon.stub(),
        getSubscriberCount: sinon.stub().returns(0)
    };
    const transparencyLog = { pruneFrom: sinon.stub().resolves() };
    const poller = new ServerPoller('bitcoin', 'mainnet', db, broadcaster,
        transparencyLog, { BLOCK_POLL_INTERVAL: 100 }, { sleep: sinon.stub().resolves() });
    poller.lastPolledBlock = 100;
    poller.lastPolledBlockHash = 'ledger|actions|contract';
    poller.reorgMarkerCursorInitialized = true;
    return { poller, db, broadcaster, transparencyLog, setMarkers,
        getStoredCursor: () => syncState };
}

async function startWithMarkerAfterFirstPoll(){
    const oldMarker = {
        id: 12,
        data: JSON.stringify({ block_index: 80, decoder_event_id: 40 })
    };
    const context = createPoller([oldMarker]);
    sinon.stub(context.poller, 'resumeCursor').resolves(100);
    context.poller.recentHashCap = 1;
    sinon.stub(context.poller, 'readReorgWindow').resolves([{
        block_index: 100,
        hash: 'ledger|actions|contract'
    }]);
    sinon.stub(context.poller, 'backfillGaps').resolves(0);
    let sleepCount = 0;
    context.poller.util.sleep.callsFake(async () => {
        sleepCount++;
        if(sleepCount === 1){
            context.setMarkers([oldMarker, {
                id: 13,
                data: JSON.stringify({ block_index: 100, decoder_event_id: 41 })
            }]);
        } else {
            context.poller.stop();
        }
    });

    await context.poller.start();
    return { context, sleepCount };
}

describe('ServerPoller indexer REORG marker rewind @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('rewinds when all three block hashes are unchanged', async function(){
        const context = createPoller([]);

        await context.poller.poll();

        assert.strictEqual(context.transparencyLog.pruneFrom.called, false);
        assert.strictEqual(context.broadcaster.broadcast.called, false);
        assert.strictEqual(context.poller.lastPolledBlock, 100);
        assert.ok(context.db.getMaxRowId.calledOnceWithExactly('events'));
        assert.strictEqual(context.db.getContentIdWindowRows.called, false);

        context.setMarkers([{
            id: 7,
            data: JSON.stringify({ block_index: 100, decoder_event_id: 51 })
        }]);

        await context.poller.poll();

        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
        assert.ok(context.broadcaster.broadcast.calledWith('bitcoin', 'mainnet', sinon.match({
            type: 'reorg', block_index: 100
        })));
        assert.strictEqual(context.poller.lastPolledBlock, 99);
        assert.strictEqual(context.poller.lastEventId, 7);
        assert.strictEqual(context.getStoredCursor(), '7');
        assert.ok(context.db.getMaxRowId.calledTwice);
        assert.ok(context.db.getContentIdWindowRows.calledOnceWithExactly('events', 0, 7));
    });

    it('seeds the cursor at startup and handles a marker arriving in the live loop', async function(){
        const { context, sleepCount } = await startWithMarkerAfterFirstPoll();

        assert.strictEqual(sleepCount, 2);
        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
        assert.ok(context.broadcaster.broadcast.calledWith('bitcoin', 'mainnet', sinon.match({
            type: 'reorg', block_index: 100
        })));
        assert.strictEqual(context.poller.lastEventId, 13);
        assert.strictEqual(context.getStoredCursor(), '13');
        assert.strictEqual(context.poller.lastPolledBlock, 99);
        assert.strictEqual(context.db.getMaxRowId.callCount, 3);
        assert.ok(context.db.getContentIdWindowRows.calledOnceWithExactly('events', 12, 13));
    });
});

describe('ServerPoller indexer REORG marker retries @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('does not process the same marker twice', async function(){
        const context = createPoller([{ id: 7, data: JSON.stringify({ block_index: 100 }) }]);
        await context.poller.handleReorgMarkers();

        assert.strictEqual(await context.poller.handleReorgMarkers(), false);
        assert.strictEqual(context.transparencyLog.pruneFrom.callCount, 1);
    });

    it('does not acknowledge a marker when transparency pruning fails', async function(){
        const context = createPoller([{ id: 7, data: JSON.stringify({ block_index: 100 }) }]);
        context.poller.lastEventId = 6;
        context.transparencyLog.pruneFrom.rejects(new Error('prune failed'));

        await assert.rejects(() => context.poller.handleReorgMarkers(), /prune failed/);

        assert.strictEqual(context.poller.lastEventId, 6);
        assert.strictEqual(context.poller.lastPolledBlock, 100);
        assert.strictEqual(context.broadcaster.broadcast.called, false);
    });
});

describe('ServerPoller indexer REORG marker cursor @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('uses the deepest fork when more than one marker arrives between polls', async function(){
        const context = createPoller([
            { id: 8, data: JSON.stringify({ block_index: 99 }) },
            { id: 9, data: JSON.stringify({ block_index: 97 }) }
        ]);
        context.poller.lastEventId = 7;

        await context.poller.handleReorgMarkers();

        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(97));
        assert.strictEqual(context.poller.lastPolledBlock, 96);
        assert.strictEqual(context.poller.lastEventId, 9);
        assert.ok(context.db.getContentIdWindowRows.calledOnceWithExactly('events', 7, 9));
    });

    it('never probes indexer markers for a decoder poller', async function(){
        const context = createPoller([]);
        context.poller.dbType = 'decoder';

        assert.deepStrictEqual(await context.poller.readNewReorgMarkers(), {
            markers: [], newestEventId: null
        });
        assert.strictEqual(context.db.getMaxRowId.called, false);
        assert.strictEqual(context.db.getContentIdWindowRows.called, false);
    });

    it('seeds the marker cursor without replaying history at startup', async function(){
        const context = createPoller([{ id: 12 }]);
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();

        assert.strictEqual(context.poller.lastEventId, 12);
        assert.strictEqual(context.poller.reorgMarkerCursorInitialized, true);
        assert.strictEqual(context.getStoredCursor(), '12');
        assert.ok(context.db.getSyncState.calledOnceWithExactly(
            'server_reorg_marker_cursor:bitcoin:mainnet:indexer', { rethrow: true }));
        assert.ok(context.db.getMaxRowId.calledOnceWithExactly('events'));
        assert.strictEqual(context.broadcaster.broadcast.called, false);
    });

    it('advances past unrelated events without broadcasting a reorg', async function(){
        const context = createPoller([{ id: 13, code: 'NOTICE', data: '{}' }]);
        context.poller.lastEventId = 12;

        assert.strictEqual(await context.poller.handleReorgMarkers(), false);

        assert.strictEqual(context.poller.lastEventId, 13);
        assert.strictEqual(context.transparencyLog.pruneFrom.called, false);
        assert.strictEqual(context.broadcaster.broadcast.called, false);
    });
});

describe('ServerPoller indexer REORG marker above cursor @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('broadcasts an above-cursor marker without advancing the poll cursor', async function(){
        const context = createPoller([
            { id: 8, data: JSON.stringify({ block_index: 102 }) }
        ]);
        context.poller.lastEventId = 7;

        assert.strictEqual(await context.poller.handleReorgMarkers(), false);

        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(102));
        assert.ok(context.broadcaster.broadcast.calledOnceWith('bitcoin', 'mainnet', sinon.match({
            type: 'reorg', block_index: 102
        })));
        assert.strictEqual(context.poller.lastPolledBlock, 100);
        assert.strictEqual(context.poller.lastPolledBlockHash, 'ledger|actions|contract');
        assert.strictEqual(context.poller.lastEventId, 8);
        assert.strictEqual(context.getStoredCursor(), '8');
    });
});

describe('ServerPoller indexer REORG marker durable cursor @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('replays a marker written while stopped from the durable cursor', async function(){
        const context = createPoller([
            { id: 12, data: JSON.stringify({ block_index: 80 }) },
            { id: 13, data: JSON.stringify({ block_index: 100 }) }
        ], '12');
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();
        await context.poller.handleReorgMarkers();

        assert.ok(context.db.getContentIdWindowRows.calledOnceWithExactly('events', 12, 13));
        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
        assert.strictEqual(context.getStoredCursor(), '13');
        assert.strictEqual(context.poller.lastPolledBlock, 99);
    });

    it('reseeds a durable cursor when the events table was rebuilt', async function(){
        const context = createPoller([{ id: 4, data: '{}' }], '20');
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();

        assert.strictEqual(context.poller.lastEventId, 4);
        assert.strictEqual(context.getStoredCursor(), '4');
    });

    it('keeps the marker cursor in memory on a read-only replica', async function(){
        const context = createPoller([{ id: 12, data: '{}' }]);
        context.transparencyLog.readOnly = true;
        context.db.setSyncState.rejects(new Error('read_only'));
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();
        context.setMarkers([{ id: 12, data: '{}' }, { id: 13, code: 'NOTICE', data: '{}' }]);
        assert.strictEqual(await context.poller.handleReorgMarkers(), false);

        assert.strictEqual(context.poller.lastEventId, 13);
        assert.strictEqual(context.db.getSyncState.called, false);
        assert.strictEqual(context.db.setSyncState.called, false);
    });
});

describe('ServerPoller indexer REORG marker first durable start @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('replays a marker written while stopped before any durable cursor existed', async function(){
        const context = createPoller([
            { id: 12, time: '2026-11-20 10:00:00', data: JSON.stringify({ block_index: 80 }) },
            { id: 13, time: '2026-11-20 10:05:00', data: JSON.stringify({ block_index: 100 }) }
        ], null, '2026-11-20 10:02:00');
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();
        assert.strictEqual(context.poller.lastEventId, 12);
        assert.strictEqual(context.getStoredCursor(), '12');
        assert.strictEqual(await context.poller.handleReorgMarkers(), true);

        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
        assert.ok(context.broadcaster.broadcast.calledOnce);
        assert.strictEqual(context.poller.lastPolledBlock, 99);
        assert.strictEqual(context.getStoredCursor(), '13');
    });

    it('replays a first-start marker stamped in the same second as the last record', async function(){
        const context = createPoller([
            { id: 13, time: '2026-11-20 10:05:00', data: JSON.stringify({ block_index: 100 }) }
        ], null, '2026-11-20 10:05:00');
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();

        assert.strictEqual(context.poller.lastEventId, 12);
        assert.strictEqual(context.getStoredCursor(), '12');
        assert.strictEqual(await context.poller.handleReorgMarkers(), true);
        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
    });

    it('does not replay a marker consumed before the first durable start', async function(){
        const context = createPoller([
            { id: 13, time: '2026-11-20 10:05:00', data: JSON.stringify({ block_index: 100 }) }
        ], null, '2026-11-20 10:06:00');
        context.poller.reorgMarkerCursorInitialized = false;

        await context.poller.initializeReorgMarkerCursor();

        assert.strictEqual(context.poller.lastEventId, 13);
        assert.strictEqual(context.getStoredCursor(), '13');
        assert.strictEqual(await context.poller.handleReorgMarkers(), false);
        assert.strictEqual(context.transparencyLog.pruneFrom.called, false);
        assert.strictEqual(context.broadcaster.broadcast.called, false);
    });
});

describe('ServerPoller indexer REORG marker cursor writes @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('handles a marker once when the durable cursor write fails', async function(){
        const context = createPoller([{ id: 13, data: JSON.stringify({ block_index: 100 }) }]);
        context.poller.lastEventId = 12;
        context.db.setSyncState.callsFake(async (key, value, opts) => {
            if(opts && opts.rethrow) throw new Error('write refused');
            return false;
        });

        assert.strictEqual(await context.poller.handleReorgMarkers(), true);
        assert.strictEqual(context.poller.lastEventId, 13);
        assert.strictEqual(await context.poller.handleReorgMarkers(), false);
        assert.ok(context.transparencyLog.pruneFrom.calledOnceWithExactly(100));
        assert.ok(context.broadcaster.broadcast.calledOnce);
    });
});
