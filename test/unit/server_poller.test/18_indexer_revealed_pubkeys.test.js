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
const Utility = require('../../../src/util');
const { withDbMixins } = require('../../helpers/db_mixins.js');

const BLOCK_INDEX = 167086;
const KNOWN_ADDRESS_ID = 26963;
const REVEALED = { address_id: KNOWN_ADDRESS_ID, pubkey: '0371ac8b18ae676b93208bf1c78be2492570db83fa2cdb6618ff2d3115005139a1' };

function createDb(txRows, pubkeyRows){
    return withDbMixins({
        dbType: 'indexer',
        getBlockHashRow: sinon.stub().resolves({
            block_index: BLOCK_INDEX, block_time: 1700000000,
            ledger_hash: 'ledger', actions_hash: 'actions', contract_hash: 'contract', state_hash: 'state'
        }),
        getTransactions: sinon.stub().resolves(txRows),
        getActions: sinon.stub().resolves([]),
        getActionScopedRows: sinon.stub().resolves([]),
        getEmissionRowsForBlock: sinon.stub().resolves([]),
        getNonEmptyActionScopedTables: sinon.stub().resolves(null),
        getStateRootsRow: sinon.stub().resolves(null),
        getStatusId: sinon.stub().resolves(null),
        findFailedAttestBatchHeads: sinon.stub().resolves([]),
        findPubkeysByAddressIds: sinon.stub().callsFake(async (ids) =>
            pubkeyRows.filter(row => ids.includes(row.address_id))),
        doQuery: sinon.stub().resolves([])
    });
}

function createPoller(db){
    const broadcaster = {
        broadcast: sinon.stub(), updateStatus: sinon.stub(),
        getSubscribers: sinon.stub().returns([]), getSubscriberCount: sinon.stub().returns(0)
    };
    return new ServerPoller('bitcoin', 'testnet', db, broadcaster, null,
        { BLOCK_POLL_INTERVAL: 3000 }, new Utility());
}

describe('ServerPoller indexer payload ships keys revealed in the block @regression', function(){
    beforeEach(function(){ sinon.stub(console, 'log'); sinon.stub(console, 'error'); });
    afterEach(function(){ sinon.restore(); });

    it('carries the pubkeys row of an existing address that first spends in this block', async function(){
        const tx = { tx_index: 660, block_index: BLOCK_INDEX, tx_hash_id: 5, source_id: KNOWN_ADDRESS_ID };
        const db = createDb([tx], [REVEALED, { address_id: 32, pubkey: '03a4' }]);

        const payload = await createPoller(db).buildBlockPayload(BLOCK_INDEX);

        assert.deepStrictEqual(payload.snapshot_rows, { pubkeys: [REVEALED] });
        assert.deepStrictEqual(db.findPubkeysByAddressIds.firstCall.args[0], [KNOWN_ADDRESS_ID]);
    });

    it('keeps pubkeys out of the data map so a replica that predates the channel still applies the block', async function(){
        const tx = { tx_index: 660, block_index: BLOCK_INDEX, tx_hash_id: 5, source_id: KNOWN_ADDRESS_ID };
        const payload = await createPoller(createDb([tx], [REVEALED])).buildBlockPayload(BLOCK_INDEX);

        assert.strictEqual(payload.data.pubkeys, undefined);
    });

    it('reads no pubkeys and adds no channel for a block without transactions', async function(){
        const db = createDb([], [REVEALED]);

        const payload = await createPoller(db).buildBlockPayload(BLOCK_INDEX);

        assert.strictEqual(payload.snapshot_rows, undefined);
        assert.strictEqual(db.findPubkeysByAddressIds.called, false);
    });

    it('adds no channel when no source in the block has a key', async function(){
        const tx = { tx_index: 661, block_index: BLOCK_INDEX, tx_hash_id: 6, source_id: 40 };

        const payload = await createPoller(createDb([tx], [REVEALED])).buildBlockPayload(BLOCK_INDEX);

        assert.strictEqual(payload.snapshot_rows, undefined);
    });

    it('fails the block on a transient pubkeys read error so it is retried', async function(){
        const tx = { tx_index: 660, block_index: BLOCK_INDEX, tx_hash_id: 5, source_id: KNOWN_ADDRESS_ID };
        const db = createDb([tx], []);
        db.findPubkeysByAddressIds = sinon.stub().rejects(Object.assign(new Error('deadlock'), { errno: 1213 }));

        await assert.rejects(createPoller(db).buildBlockPayload(BLOCK_INDEX), /deadlock/);
    });

    it('skips the channel when the source has no pubkeys table', async function(){
        const tx = { tx_index: 660, block_index: BLOCK_INDEX, tx_hash_id: 5, source_id: KNOWN_ADDRESS_ID };
        const db = createDb([tx], []);
        db.findPubkeysByAddressIds = sinon.stub().rejects(
            Object.assign(new Error("Table 'pubkeys' doesn't exist"), { errno: 1146, code: 'ER_NO_SUCH_TABLE' }));

        const payload = await createPoller(db).buildBlockPayload(BLOCK_INDEX);

        assert.strictEqual(payload.snapshot_rows, undefined);
    });
});
