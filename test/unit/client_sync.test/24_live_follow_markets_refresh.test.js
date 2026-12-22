// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// markets rides no per-block channel, so a follower that keeps pace with its source
// only receives it through the periodic equal-tip refresh. These cases pin that the
// refresh carries re-stamped and new market rows, and stays write-free otherwise.

const {
    assert, sinon, registerClientSyncHooks
} = require('./support');
const ClientApplier = require('../../../src/client/applier');

let sync, db, applier;

function assignState(state){
    ({ sync, db, applier } = state);
}

// The replica stamps as a stale follower held them, against a source dump that
// re-stamped one pair and created another after the last real catch-up.
function equalTipMarketsDump(tip){
    const held = { id: 3, tick1_id: 0, tick2_id: 19, coin1_id: 4, coin2_id: 4, last_updated: 1797800000 };
    const restamped = { id: 2, tick1_id: 0, tick2_id: 17, coin1_id: 4, coin2_id: 4,
        tick1_price: '0.5', last_updated: 1797872417 };
    const added = { id: 9, tick1_id: 0, tick2_id: 42, coin1_id: 4, coin2_id: 4,
        tick1_price: '1', last_updated: 1797857620 };
    const stamps = [
        { id: 2, tick1_id: 0, tick2_id: 17, coin1_id: 4, coin2_id: 4, last_updated: 1797743739 },
        held
    ];
    const lookupDb = { findMarketStampsByIds: sinon.stub().resolves(stamps) };
    applier.findChangedMarkets.callsFake(rows =>
        ClientApplier.prototype.findChangedMarkets.call({ db: lookupDb }, rows));
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: tip,
            since_block: tip,
            tables: { blocks: [{ block_index: tip }], markets: [restamped, held, added] }
        },
        skipLookups: false
    });
    return { restamped, held, added };
}

async function testEqualTipRefreshAppliesChangedMarkets(){
    db.getLastBlock.resolves(68202060);
    const { restamped, held, added } = equalTipMarketsDump(68202060);

    const result = await sync.downloadIncrementalCatchUpPass('source', 68202060, 68202060, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.applyMarketsRefresh.calledOnce, true,
        'a replica at the source tip must still take the re-stamped and new markets rows');
    assert.deepStrictEqual(applier.applyMarketsRefresh.firstCall.args,
        [1, [restamped, added], [restamped, held, added], 68202060]);
    assert.strictEqual(applier.applyIncrementalSnapshot.called, false,
        'equal-tip block-range tables must not reach the applier');
}

async function testUnchangedMarketsSkipApplyLock(){
    db.getLastBlock.resolves(100);
    applier.findChangedMarkets.resolves([]);
    const lock = sinon.spy(sync, 'withApplyLock');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { markets: [{ id: 3, tick1_id: 0, tick2_id: 19, last_updated: 5 }] }
        },
        skipLookups: false
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.findChangedMarkets.calledOnce, true);
    assert.strictEqual(lock.called, false, 'markets held as sent must not take the apply lock');
    assert.strictEqual(applier.applyMarketsRefresh.called, false);
}

async function testStaleEqualTipMarketsSkipApply(){
    db.getLastBlock.resolves(68202061);
    equalTipMarketsDump(68202060);

    const result = await sync.downloadIncrementalCatchUpPass('source', 68202060, 68202060, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.applyMarketsRefresh.called, false,
        'a markets dump downloaded for an old committed tip must not apply');
}

// A duplicate key on the markets upsert would halt the replica through the catch-up
// failure path on its second sighting; markets is display-only, so it must not.
async function testMarketsDuplicateKeyNeverHalts(){
    db.getLastBlock.resolves(100);
    const epoch = { epoch: 10, start_block: 91, end_block: 100, merkle_root: 'late-root', leaf_count: 10 };
    const row = { id: 9, tick1_id: 0, tick2_id: 42, last_updated: 5 };
    const dup = Object.assign(new Error("Duplicate entry '9' for key 'PRIMARY'"),
        { errno: 1062, code: 'ER_DUP_ENTRY', upsertTable: 'markets' });
    applier.findChangedMarkets.resolves([row]);
    applier.applyMarketsRefresh.rejects(dup);
    sinon.stub(sync, 'prepareCatchUpFromTip').resolves(true);
    sinon.stub(sync, 'failOverCatchUp').resolves(false);
    const failureHandler = sinon.spy(sync, 'handleIncrementalCatchUpFailure');
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { markets: [row], merkle_epochs: [epoch] }
        },
        skipLookups: false
    });

    await sync.runIncrementalCatchUp(true, 'source');
    await sync.runIncrementalCatchUp(true, 'source');

    assert.strictEqual(applier.applyMarketsRefresh.callCount, 2);
    assert.strictEqual(failureHandler.called, false, 'a markets fault must not reach the catch-up failure path');
    assert.strictEqual(sync._halted, null);
    assert.strictEqual(applier.applyMerkleEpochsRefresh.callCount, 2,
        'a markets fault must not hold back the epoch refresh in the same pass');
}

async function testMarketsReadFailureKeepsPass(){
    db.getLastBlock.resolves(100);
    applier.findChangedMarkets.rejects(new Error('markets read failed'));
    sinon.stub(sync, 'downloadIncrementalCatchUp').resolves({
        snapshotData: {
            schema_version: 1,
            block_height: 100,
            since_block: 100,
            tables: { markets: [{ id: 9, tick1_id: 0, tick2_id: 42, last_updated: 5 }] }
        },
        skipLookups: false
    });

    const result = await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

    assert.strictEqual(result, null);
    assert.strictEqual(applier.applyMarketsRefresh.called, false);
    assert.strictEqual(sync._halted, null);
}

describe('ClientSync live-follow markets refresh', function(){
    registerClientSyncHooks(assignState);

    it('applies re-stamped and new markets rows while already at the source tip',
        testEqualTipRefreshAppliesChangedMarkets);
    it('does no write or apply-lock work when every markets row is held as sent',
        testUnchangedMarketsSkipApplyLock);
    it('skips an equal-tip markets dump when the committed tip moved during download',
        testStaleEqualTipMarketsSkipApply);
    it('never halts the replica or holds back epochs on a markets duplicate key',
        testMarketsDuplicateKeyNeverHalts);
    it('treats a failed markets read as nothing to refresh',
        testMarketsReadFailureKeepsPass);
});
