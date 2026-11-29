// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later

const assert = require('assert');
const sinon = require('sinon');
const axios = require('axios');
const ClientSync = require('../../src/client/sync');

function decoderContext(){
    let ctx = Object.create(ClientSync.prototype);
    Object.assign(ctx, {
        dbType: 'decoder',
        chain: 'bitcoin',
        network: 'mainnet',
        config: {},
        sources: ['http://source1:3006', 'http://source2:3006'],
        lastAppliedBlock: 100,
        db: { getTableCount: sinon.stub().resolves(9) },
        upstreamHeaders: () => ({}),
        isTruncated: () => false,
        primarySourceIndex: () => 0,
        bootstrapPeerIndices: () => [1]
    });
    return ctx;
}

describe('decoder bootstrap count height gate', function(){
    beforeEach(function(){
        sinon.stub(console, 'log');
    });

    afterEach(function(){
        sinon.restore();
    });

    function returnCountsAt(height){
        sinon.stub(axios, 'get').resolves({ data: {
            block_height: 100,
            table_counts_height: height,
            table_counts: { transactions: 10 }
        } });
    }

    it('does not compare snapshot counts labelled with another height', async function(){
        let ctx = decoderContext();
        returnCountsAt(101);

        assert.strictEqual(await ctx.bootstrapVerifySnapshot(), true);
        assert.strictEqual(ctx.db.getTableCount.called, false);
    });

    it('does not compare reconciled counts labelled with another height', async function(){
        let ctx = decoderContext();
        ctx.reconcileDispensers = sinon.stub().resolves(true);
        returnCountsAt(101);

        await ctx.reconcileBootstrapDecoder('http://source1:3006');
        assert.strictEqual(ctx.db.getTableCount.called, false);
    });

    it('compares snapshot counts labelled with the snapshot height', async function(){
        let ctx = decoderContext();
        returnCountsAt(100);

        assert.strictEqual(await ctx.bootstrapVerifySnapshot(), true);
        assert.strictEqual(ctx.db.getTableCount.calledOnceWith('transactions'), true);
    });
});
