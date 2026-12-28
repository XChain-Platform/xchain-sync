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

const { assert, sinon, axios, registerClientSyncHooks } = require('../support');

const MATCHING = {
    block_height: '100', ledger_hash: 'ledger', actions_hash: 'actions', contract_hash: 'contract'
};

let sync, db, applier;

function assignState(state){
    ({ sync, db, applier } = state);
}

function localTip(blockTime = 100){
    return {
        block_index: 100, block_time: blockTime,
        ledger_hash: 'ledger', actions_hash: 'actions', contract_hash: 'contract'
    };
}

function equalTip(tables, tipHashes){
    return {
        snapshotData: { schema_version: 1, block_height: 100, since_block: 100, tables },
        skipLookups: false,
        tipHashes
    };
}

describe('ClientSync equal-tip source parity', function(){
    registerClientSyncHooks(assignState);

    it('carries snapshot tip headers into the catch-up result', async function(){
        const snapshot = { schema_version: 1, block_height: 100, since_block: 100, tables: {} };
        sinon.stub(axios, 'get').resolves({
            data: Buffer.from(JSON.stringify(snapshot)),
            headers: {
                'x-block-height': '100', 'x-ledger-hash': 'ledger',
                'x-actions-hash': 'actions', 'x-contract-hash': 'contract'
            }
        });

        const result = await sync.downloadIncrementalCatchUp('source', 100, true);

        assert.deepStrictEqual(result.tipHashes, Object.assign({ block_hash: null }, MATCHING));
    });

    it('skips pubkeys and epochs when the source tip hashes differ', async function(){
        db.getBlockHashRow.resolves(localTip());
        const pubkeys = [{ address_id: 9, pubkey: 'orphan-key' }];
        const epochs = [{ epoch: 10, start_block: 91, end_block: 100 }];
        sinon.stub(sync, 'downloadIncrementalCatchUp').resolves(equalTip(
            { pubkeys, merkle_epochs: epochs }, Object.assign({}, MATCHING, { ledger_hash: 'other' })
        ));

        await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

        assert.strictEqual(applier.findMissingPubkeys.called, false);
        assert.strictEqual(applier.applyPubkeyRefresh.called, false);
        assert.strictEqual(applier.applyMerkleEpochsRefresh.called, false);
    });

    it('skips pubkeys but keeps epochs when source hashes are unavailable', async function(){
        db.getLastBlock.resolves(100);
        const pubkeys = [{ address_id: 9, pubkey: 'missing-key' }];
        const epochs = [{ epoch: 10, start_block: 91, end_block: 100 }];
        sinon.stub(sync, 'downloadIncrementalCatchUp').resolves(equalTip(
            { pubkeys, merkle_epochs: epochs }, Object.assign({}, MATCHING, { ledger_hash: null })
        ));

        await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

        assert.strictEqual(applier.findMissingPubkeys.called, false);
        assert.strictEqual(applier.applyPubkeyRefresh.called, false);
        assert.strictEqual(applier.applyMerkleEpochsRefresh.calledOnceWith(1, epochs), true);
    });
});

describe('ClientSync equal-tip source parity', function(){
    registerClientSyncHooks(assignState);

    it('skips pubkeys when the source block time differs', async function(){
        db.getBlockHashRow.resolves(localTip(100));
        const pubkeys = [{ address_id: 9, pubkey: 'orphan-key' }];
        sinon.stub(sync, 'downloadIncrementalCatchUp').resolves(equalTip({
            blocks: [{ block_index: 100, block_time: 101 }], pubkeys
        }, MATCHING));

        await sync.downloadIncrementalCatchUpPass('source', 100, 100, true);

        assert.strictEqual(applier.findMissingPubkeys.called, false);
        assert.strictEqual(applier.applyPubkeyRefresh.called, false);
    });
});
