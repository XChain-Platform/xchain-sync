// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

'use strict';

const assert = require('assert');
const sinon = require('sinon');
const ServerPoller = require('../../../src/server/poller');

function createDatabase(events, state){
    return {
        dbType: 'indexer',
        getMaxRowId: sinon.stub().callsFake(async () =>
            events.length === 0 ? null : Math.max(...events.map(row => row.id))),
        getContentIdWindowRows: sinon.stub().callsFake(async (table, afterId, newestEventId) =>
            events.filter(row => row.id > afterId && row.id <= newestEventId)),
        getSyncState: sinon.stub().callsFake(async key => state.get(key) || null),
        setSyncState: sinon.stub().callsFake(async (key, value) => {
            state.set(key, String(value));
            return true;
        })
    };
}

function createPoller(db, transparencyLog, broadcaster){
    return new ServerPoller('bitcoin', 'mainnet', db, broadcaster, transparencyLog,
        { BLOCK_POLL_INTERVAL: 100 }, { sleep: sinon.stub().resolves() });
}

describe('ServerPoller durable REORG marker cursor @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('replays a marker written between stop and start at its fork height', async function(){
        const events = [{ id: 40, code: 'NOTICE', data: '{}' }];
        const state = new Map();
        const db = createDatabase(events, state);
        const transparencyLog = { pruneFrom: sinon.stub().resolves() };
        const broadcaster = {
            broadcast: sinon.stub(),
            updateStatus: sinon.stub(),
            getSubscriberCount: sinon.stub().returns(0)
        };
        const stopped = createPoller(db, transparencyLog, broadcaster);

        await stopped.initializeReorgMarkerCursor();
        stopped.running = true;
        stopped.stop();

        events.push({
            id: 41,
            code: 'REORG',
            data: JSON.stringify({ block_index: 75 })
        });

        const restarted = createPoller(db, transparencyLog, broadcaster);
        sinon.stub(restarted, 'resumeCursor').resolves(100);
        restarted.recentHashCap = 1;
        sinon.stub(restarted, 'readReorgWindow').resolves([{
            block_index: 100,
            hash: 'ledger|actions|contract'
        }]);
        sinon.stub(restarted, 'backfillGaps').resolves(0);
        sinon.stub(restarted, 'updateStatus').resolves();
        sinon.stub(restarted, 'sourceBlockHash').resolves('fork-parent');
        sinon.stub(restarted, 'pollLoop').callsFake(async () => {
            await restarted.handleReorgMarkers();
            restarted.stop();
        });

        await restarted.start();

        const key = 'server_reorg_marker_cursor:bitcoin:mainnet:indexer';
        assert.ok(db.getContentIdWindowRows.calledOnceWithExactly('events', 40, 41));
        assert.ok(transparencyLog.pruneFrom.calledOnceWithExactly(75));
        assert.ok(broadcaster.broadcast.calledOnceWith('bitcoin', 'mainnet', sinon.match({
            type: 'reorg', block_index: 75
        })));
        assert.strictEqual(restarted.lastPolledBlock, 74);
        assert.strictEqual(restarted.lastEventId, 41);
        assert.strictEqual(state.get(key), '41');
    });
});
