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

let sync, db, applier, config;

function assignState(state){
    ({ sync, db, applier, config } = state);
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

        assert.strictEqual(applier.applyMerkleEpochsRefresh.calledOnce, true);
        assert.strictEqual(applier.applyMerkleEpochsRefresh.firstCall.args[0], 1);
        assert.deepStrictEqual(applier.applyMerkleEpochsRefresh.firstCall.args[1], [committedEpoch]);
        assert.strictEqual(applier.applyIncrementalSnapshot.called, false,
            'the current block and action rows must not be replayed through the full apply');
        assert.strictEqual(sync.downloadIncrementalCatchUp.firstCall.args[1], 100,
            'an equal-tip refresh must be able to fetch a root committed after that tip');
        assert.strictEqual(sync.lastAppliedBlock, 100, 'no block gap was needed to fetch the epoch');

        await sync.stop();
        await clock.tickAsync(1000);
        assert.strictEqual(sync.downloadIncrementalCatchUp.callCount, 1,
            'stopping the client must cancel periodic catch-up');
}

async function testEmptyEpochRefreshSkipsApplyLock(){
    sync.running = true;
    db.getLastBlock.resolves(100);
    const lock = sinon.spy(sync, 'withApplyLock');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { merkle_epochs: [] }
        },
        skipLookups: false
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

    assert.strictEqual(result, null);
    assert.strictEqual(lock.called, false, 'an empty refresh must not take the apply lock');
    assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false);
    assert.strictEqual(applier.applyIncrementalSnapshot.called, false);
}

describe('ClientSync live-follow merkle epoch catch-up', function(){
    registerClientSyncHooks(assignState);

    it('periodically catches up late epoch roots without a stream gap, overlap, or resume',
        testLiveFollowEpochCatchUp);
    it('skips an empty equal-tip epoch refresh without taking the apply lock',
        testEmptyEpochRefreshSkipsApplyLock);
});
