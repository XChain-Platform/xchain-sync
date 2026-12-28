// Copyright © 2025-2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC - https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

'use strict';

const assert = require('assert');
const fixtures = require('../helpers/fixtures');
const ServerProcess = require('../helpers/serverProcess');
const ClientProcess = require('../helpers/clientProcess');
const { waitForReplicaBlock } = require('../helpers/waitFor');
const { assertReplicaByteIdentical } = require('../helpers/assertions');
const {
    ResumeParityLifecycle,
    SERVER_PORT,
    waitForConnected
} = require('./helpers/resume_parity_harness');

// Replacement blocks take fresh global indexes, as on a real chain.
const REPLACEMENT = { indexOffset: 10000, creditAmount: '1001' };

let sourceDb, replicaDb, server, client;
const lifecycle = new ResumeParityLifecycle((state) => {
    sourceDb = state.sourceDb;
    replicaDb = state.replicaDb;
    server = state.server;
    client = state.client;
});

// Bring a replica to `tip`, disconnect it, and stop the background polls so the
// test alone decides when the source poller sees the reorg.
async function replicaStoppedAt(tip){
    await fixtures.seedBlocks(sourceDb, 1, tip);
    server = lifecycle.setServer(new ServerProcess(sourceDb, SERVER_PORT));
    await server.start();
    clearInterval(server.pollInterval);
    client = lifecycle.setClient(new ClientProcess(replicaDb, server.getUrl()));
    await client.start();
    await waitForReplicaBlock(replicaDb, tip, 15000);
    await client.stop();
}

// Rewind the source blocks the way the indexer does: it never touches the poller's
// log, so put back the rows the shared fixture deletes along with the blocks.
async function rewindBlocksOnly(from){
    const recorded = await sourceDb.findSyncMetaRange(from, from + 100, 100);
    await fixtures.deleteBlocksFrom(sourceDb, from);
    for (const row of recorded)
        await sourceDb.recordSyncMetaHashes(row.block_index, row.block_time,
            row.ledger_hash, row.actions_hash, row.contract_hash);
    assert.ok(recorded.length > 0, 'the log must hold the orphaned rows for this scenario');
}

async function finishAndCompare(tip){
    await fixtures.seedBlocks(sourceDb, tip, tip, REPLACEMENT);
    await server.pollUntil(tip);
    await waitForReplicaBlock(replicaDb, tip, 30000);
    await client.drainEvents();
    assert.strictEqual(client.sync.isHalted(), false, 'the replica must converge without a halt');
    await assertReplicaByteIdentical(sourceDb, replicaDb);
}

// Blocks 19 and 20 are replaced while the replica is away. It catches up before the
// poller notices, then reconnects after the reorg event has already gone out.
async function replacedBlocksCatchUp(){
    this.timeout(90000);
    await replicaStoppedAt(18);
    await fixtures.seedBlocks(sourceDb, 19, 20);
    await server.pollUntil(20);
    await rewindBlocksOnly(19);
    await fixtures.seedBlocks(sourceDb, 19, 20, REPLACEMENT);

    client = lifecycle.setClient(new ClientProcess(replicaDb, server.getUrl()));
    await client.incrementalCatchUp(19);
    assert.strictEqual(client.getLastAppliedBlock(), 20);

    await server.poll();
    await server.pollUntil(20);
    await client.connectLive();
    await waitForConnected(client);
    await finishAndCompare(21);
}

// The replica catches up while the source is rewound to 18 and not yet regrown, so
// the reorg event names a height above its tip and it has nothing to roll back.
async function rewoundTipCatchUp(){
    this.timeout(90000);
    await replicaStoppedAt(17);
    await fixtures.seedBlocks(sourceDb, 18, 19);
    await server.pollUntil(19);
    await rewindBlocksOnly(19);

    client = lifecycle.setClient(new ClientProcess(replicaDb, server.getUrl()));
    await client.connectLive();
    await waitForConnected(client);
    await waitForReplicaBlock(replicaDb, 18, 15000);

    await server.poll();
    await client.drainEvents();
    await fixtures.seedBlocks(sourceDb, 19, 20, REPLACEMENT);
    await finishAndCompare(21);
}

describe('E2E: Disconnect/Resume Parity', function() {
    lifecycle.registerHooks();
    describe('10.7 Catch-up served before the source log is pruned', function() {
        it('replaced blocks arrive with their own transparency rows', replacedBlocksCatchUp);
        it('a rewound source ships no transparency row above its tip', rewoundTipCatchUp);
    });
});
