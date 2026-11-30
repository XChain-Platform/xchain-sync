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
const TransparencyLog = require('../../../src/server/transparency_log');
const ServerPoller = require('../../../src/server/poller');

const hashes = {
    ledger_hash: 'ledger',
    actions_hash: 'actions',
    contract_hash: 'contracts'
};

function distinguishesBlockTimes(){
    const first = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000000 }, hashes));
    const second = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000001 }, hashes));

    assert.notStrictEqual(first, second);
    assert.strictEqual(TransparencyLog.sameIdentity(first, second), false);
}

function matchesLegacyIdentity(){
    const timed = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000000 }, hashes));
    const legacy = TransparencyLog.blockIdentity(Object.assign({ block_time: null }, hashes));

    assert.strictEqual(legacy, 'ledger|actions|contracts');
    assert.strictEqual(TransparencyLog.sameIdentity(timed, legacy), true);
    assert.strictEqual(TransparencyLog.sameIdentity(legacy, timed), true);
}

async function includesDurableBlockTime(){
    const db = {
        findSyncMetaRange: async (start, end, limit) => {
            assert.deepStrictEqual([start, end, limit], [42, 42, 1]);
            return [Object.assign({ block_index: 42, block_time: '1700000000' }, hashes)];
        }
    };
    const log = new TransparencyLog(db);

    assert.strictEqual(await log.getRecordedHash(42),
        'ledger|actions|contracts/1700000000');
}

async function detectsTimedReplacement(){
    const log = new TransparencyLog({
        findSyncMetaRange: async () => [Object.assign({ block_index: 42, block_time: '1700000000' }, hashes)]
    });
    let prunedFrom = null;
    log.pruneFrom = async blockIndex => { prunedFrom = blockIndex; };
    const events = [];
    const poller = Object.assign(Object.create(ServerPoller.prototype), {
        chain: 'bitcoin', network: 'mainnet', dbType: 'indexer',
        db: { getBlockHashRow: async () => Object.assign({ block_index: 42,
            block_time: '1700000001' }, hashes) },
        broadcaster: { broadcast: (...args) => events.push(args[2]) },
        transparencyLog: log, lastPolledBlock: 42,
        recentBroadcastHashes: new Map(), updateStatus: async () => {}
    });
    poller.lastPolledBlockHash = await log.getRecordedHash(42);

    assert.strictEqual(await poller.handleNetForwardReorg(), true);
    assert.strictEqual(prunedFrom, 42);
    assert.deepStrictEqual(events.map(event => event.block_index), [42]);
}

describe('TransparencyLog block identity block_time', function(){
    it('distinguishes equal hashes with different non-null block times', distinguishesBlockTimes);
    it('matches a timed identity with a legacy row whose block time is null', matchesLegacyIdentity);
    it('includes durable block time when reading the recorded identity', includesDurableBlockTime);
    it('detects a durable equal-hash replacement with a different block time', detectsTimedReplacement);
});
