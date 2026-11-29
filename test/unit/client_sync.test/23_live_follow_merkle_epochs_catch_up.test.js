// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const {
    assert, sinon, registerClientSyncHooks
} = require('./support');

let sync, db, config;

function assignState(state){
    ({ sync, db, config } = state);
}

async function testLiveFollowEpochCatchUp(){
        const clock = sinon.useFakeTimers();
        config.WS_STATUS_INTERVAL = 1000;
        sync.running = true;
        sync.lastAppliedBlock = 100;
        db.getLastBlock.resolves(100);
        sinon.stub(sync, 'connectWebSockets');
        sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);

        let finishDownload;
        const download = new Promise(resolve => { finishDownload = resolve; });
        sinon.stub(sync, 'downloadIncrementalCatchUp').returns(download);
        let replicaEpochs = [];
        let appliedTables = [];
        sync.applier.applyIncrementalSnapshot.callsFake(async snapshot => {
            appliedTables = Object.keys(snapshot.tables);
            replicaEpochs = snapshot.tables.merkle_epochs.slice();
        });

        sync.beginLiveFollow();
        const committedEpoch = {
            epoch: 10, start_block: 91, end_block: 100, merkle_root: 'late-root', leaf_count: 10
        };

        await clock.tickAsync(1000);
        const catchUp = sync._catchUpInFlight;
        await clock.tickAsync(1000);
        assert.strictEqual(sync.downloadIncrementalCatchUp.callCount, 1,
            'a timer tick must not overlap the active catch-up');

        finishDownload({
            snapshotData: {
                schema_version: 1,
                block_height: 100,
                since_block: 100,
                tables: {
                    blocks: [{ block_index: 100 }],
                    actions: [{ action_index: 500 }],
                    merkle_epochs: [committedEpoch]
                }
            },
            skipLookups: false
        });
        await catchUp;

        assert.deepStrictEqual(replicaEpochs, [committedEpoch]);
        assert.deepStrictEqual(appliedTables, ['merkle_epochs'],
            'the current block and action rows must not be replayed');
        assert.strictEqual(sync.downloadIncrementalCatchUp.firstCall.args[1], 100,
            'an equal-tip refresh must be able to fetch a root committed after that tip');
        assert.strictEqual(sync.lastAppliedBlock, 100, 'no block gap was needed to fetch the epoch');

        await sync.stop();
        await clock.tickAsync(1000);
        assert.strictEqual(sync.downloadIncrementalCatchUp.callCount, 1,
            'stopping the client must cancel periodic catch-up');
}

describe('ClientSync live-follow merkle epoch catch-up', function(){
    registerClientSyncHooks(assignState);

    it('periodically catches up late epoch roots without a stream gap, overlap, or resume',
        testLiveFollowEpochCatchUp);
});
