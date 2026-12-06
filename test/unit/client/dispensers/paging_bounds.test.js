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
const axios = require('axios');
const ClientSync = require('../../../../src/client/sync');
const { SCHEMA_VERSION } = require('../../../../src/schema/version');

const SOURCE = 'http://source:3006';

function body(overrides){
    return Buffer.from(JSON.stringify(Object.assign({
        schema_version: SCHEMA_VERSION.decoder, has_more: false, rows: []
    }, overrides)));
}

function context(maxBytes){
    return {
        dbType: 'decoder', chain: 'bitcoin', network: 'mainnet',
        config: { SNAPSHOT_MAX_CONTENT: maxBytes || 4096 }, lastAppliedBlock: 10,
        applier: { applyDispensersReplace: sinon.stub().resolves() },
        withApplyLock: async fn => fn(), healSchemaIfStale: sinon.stub().resolves()
    };
}

async function reconcile(ctx){
    return ClientSync.prototype.reconcileDispensers.call(ctx, SOURCE);
}

function registerCursorProgressTests(){
    it('fails closed when a source repeats or reverses its cursor', async function(){
        for(const next of [{ max_tx: 5, max_addr: 2 }, { max_tx: 4, max_addr: 9 }]){
            const ctx = context();
            const get = sinon.stub(axios, 'get')
                .onFirstCall().resolves({ data: body({ has_more: true,
                    max_tx: 5, max_addr: 2, rows: [{ tx_index: 1 }] }) })
                .onSecondCall().resolves({ data: body(Object.assign({ has_more: true,
                    rows: [{ tx_index: 2 }] }, next)) });

            assert.strictEqual(await reconcile(ctx), false);
            assert.strictEqual(get.callCount, 2);
            assert.strictEqual(ctx.applier.applyDispensersReplace.called, false);
            sinon.restore();
            sinon.stub(console, 'log'); sinon.stub(console, 'error');
        }
    });

    it('rejects a missing or non-numeric cursor before requesting another page', async function(){
        for(const cursor of [{ max_tx: 1 }, { max_tx: 'no', max_addr: 2 }]){
            const ctx = context();
            const get = sinon.stub(axios, 'get').resolves({ data: body(Object.assign({
                has_more: true, rows: [{ tx_index: 1 }]
            }, cursor)) });

            assert.strictEqual(await reconcile(ctx), false);
            assert.strictEqual(get.callCount, 1);
            assert.strictEqual(ctx.applier.applyDispensersReplace.called, false);
            sinon.restore();
            sinon.stub(console, 'log'); sinon.stub(console, 'error');
        }
    });
}

function registerTotalBytesTest(){
    it('caps total decoded bytes across individually valid pages', async function(){
        const first = body({ has_more: true, max_tx: 1, max_addr: 1,
            rows: [{ tx_index: 1, padding: 'x'.repeat(80) }] });
        const second = body({ has_more: false,
            rows: [{ tx_index: 2, padding: 'x'.repeat(80) }] });
        const ctx = context(first.length + second.length - 1);
        sinon.stub(axios, 'get').onFirstCall().resolves({ data: first })
            .onSecondCall().resolves({ data: second });

        assert.strictEqual(await reconcile(ctx), false);
        assert.strictEqual(ctx.applier.applyDispensersReplace.called, false);
    });
}

function registerPageLimitTest(){
    it('throws instead of applying a partial dump when the page limit is exhausted', async function(){
        const ctx = context(1024 * 1024);
        const get = sinon.stub(axios, 'get').callsFake(async () => {
            const n = get.callCount;
            return { data: body({ has_more: true, max_tx: n, max_addr: 1,
                rows: [{ tx_index: n }] }) };
        });

        assert.strictEqual(await reconcile(ctx), false);
        assert.strictEqual(get.callCount, 1000);
        assert.strictEqual(ctx.applier.applyDispensersReplace.called, false);
    });
}

function registerHappyPathTest(){
    it('still applies a complete advancing two-page dump', async function(){
        const ctx = context();
        sinon.stub(axios, 'get')
            .onFirstCall().resolves({ data: body({ has_more: true, max_tx: 1,
                max_addr: 2, rows: [{ tx_index: 1 }] }) })
            .onSecondCall().resolves({ data: body({ rows: [{ tx_index: 2 }] }) });

        assert.strictEqual(await reconcile(ctx), true);
        assert.deepStrictEqual(ctx.applier.applyDispensersReplace.firstCall.args[0],
            [{ tx_index: 1 }, { tx_index: 2 }]);
    });
}

describe('ClientSync dispenser paging bounds @regression', function(){
    beforeEach(function(){ sinon.stub(console, 'log'); sinon.stub(console, 'error'); });
    afterEach(function(){ sinon.restore(); });
    registerCursorProgressTests();
    registerTotalBytesTest();
    registerPageLimitTest();
    registerHappyPathTest();
});
