// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.
//
// /health is the route ModuleService points the sync container's Docker probe at,
// and its verdict was built from two server-side signals only: the database
// circuit state and ServerPoller.pollErrorCount. SyncService.getPoller returns
// null in client mode, so that count is a constant 0 on every replica, and a
// durable halt leaves the database perfectly healthy with its circuit closed. A
// client held on a halt after a reboot therefore answered 200 'healthy' while
// applying no blocks at all, for as long as nobody read /status by hand.

const assert = require('assert');
const http = require('http');
const { buildHealthEntry, healthEntryDegraded, createApp } = require('../../src/api');
const ClientSync = require('../../src/client/sync');
const ClientApplier = require('../../src/client/applier');
const { SCHEMA_VERSION } = require('../../src/schema/version');

function mockService(clientState){
    return {
        getPoller: () => null,                       // client mode: never a poller
        getClientSyncState: () => clientState
    };
}

const HEALTHY_DB = { circuitState: 'closed' };
const HEALTH_CFG = {
    SYNC_MODE: 'client', SYNC_API_KEY: '', TRUST_PROXY: false,
    SNAPSHOT_RATE_FULL: 100, SNAPSHOT_RATE_INCR: 100, TRANSPARENCY_RATE_LIMIT: 100
};

function beginStalledReplicaApply(){
    let rejectRead;
    const applier = new ClientApplier({
        dbType: 'indexer',
        getBlockHashRow: () => new Promise((resolve, reject) => { rejectRead = reject; })
    }, {});
    applier.replicaApplyStallMs = 0;
    const clientSync = Object.create(ClientSync.prototype);
    clientSync.applier = applier;
    const service = {
        isReady: () => true,
        getHubConfigAgeSeconds: () => 0,
        getChains: () => [{ coin: 'bitcoin', network: 'mainnet', dbType: 'indexer' }],
        getDatabase: () => HEALTHY_DB,
        getPoller: () => null,
        getClientSync: () => clientSync,
        getClientSyncState: () => ({
            halted: false,
            haltInfo: null,
            upstreamReplica: { stale: false, secondsBehind: 0, sourceHeight: 812345 }
        })
    };
    const applying = applier.applyBlock({
        block_index: 812346,
        schema_version: SCHEMA_VERSION.indexer,
        data: {}
    });
    return { service, applying, rejectRead: error => rejectRead(error) };
}

describe('/health upstream replica verdict', function(){

    it('degrades while an upstream replica database is stalled', function(){
        let entry = buildHealthEntry(
            mockService({
                halted: false,
                haltInfo: null,
                upstreamReplica: { stale: true, secondsBehind: 900, sourceHeight: 812345 }
            }),
            'client', HEALTHY_DB, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(entry.upstream_replica_stale, true);
        assert.strictEqual(entry.upstream_replica_seconds_behind, 900);
        assert.strictEqual(healthEntryDegraded(entry), true,
            'a speaking source backed by a stalled replica database must degrade health');
    });

    it('keeps a measured-fresh upstream replica healthy', function(){
        let entry = buildHealthEntry(
            mockService({
                halted: false,
                haltInfo: null,
                upstreamReplica: { stale: false, secondsBehind: 2, sourceHeight: 812345 }
            }),
            'client', HEALTHY_DB, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(entry.upstream_replica_stale, false);
        assert.strictEqual(entry.upstream_replica_seconds_behind, 2);
        assert.strictEqual(healthEntryDegraded(entry), false);
    });

});

describe('/health local replica apply verdict', function(){

    it('returns HTTP 503 degraded while a production replica apply is stalled', async function(){
        const stalled = beginStalledReplicaApply();
        const server = http.createServer(createApp(stalled.service, HEALTH_CFG));
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        await new Promise(resolve => setImmediate(resolve));
        let applySettled = false;
        try {
            const response = await fetch('http://127.0.0.1:' + server.address().port + '/health');
            const body = await response.json();
            assert.strictEqual(response.status, 503);
            assert.strictEqual(body.status, 'degraded');
            assert.strictEqual(body.databases[0].replica_apply_stalled, true);

            stalled.rejectRead(new Error('replica database unavailable'));
            await assert.rejects(stalled.applying, /replica database unavailable/);
            applySettled = true;

            const recoveredResponse = await fetch('http://127.0.0.1:' + server.address().port + '/health');
            const recoveredBody = await recoveredResponse.json();
            assert.strictEqual(recoveredResponse.status, 200);
            assert.strictEqual(recoveredBody.status, 'healthy');
            assert.strictEqual(recoveredBody.databases[0].replica_apply_stalled, false);
        } finally {
            if(!applySettled){
                stalled.rejectRead(new Error('replica database unavailable'));
                await assert.rejects(stalled.applying, /replica database unavailable/);
            }
            server.closeAllConnections();
            await new Promise(resolve => server.close(resolve));
        }
    });
});

describe('/health halt verdict', function(){

    it('degrades on a halted client and names the halt', function(){
        let entry = buildHealthEntry(
            mockService({ halted: true, haltInfo: { blockIndex: 812345, reason: 'state-hash-divergence' } }),
            'client', HEALTHY_DB, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(entry.halted, true);
        assert.strictEqual(entry.halt_reason, 'state-hash-divergence');
        assert.strictEqual(entry.halt_block, 812345);
        assert.strictEqual(healthEntryDegraded(entry), true,
            'a replica that has stopped replicating must not read healthy');
    });

    it('stays healthy for a running client on a healthy database', function(){
        // Negative control for the test above: the halt check must not turn every
        // client into a permanent 503, or the probe stops carrying any signal.
        let entry = buildHealthEntry(
            mockService({ halted: false, haltInfo: null }),
            'client', HEALTHY_DB, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(entry.halted, false);
        assert.strictEqual(entry.halt_reason, null);
        assert.strictEqual(healthEntryDegraded(entry), false);
    });

    it('still degrades on an open circuit, halt or no halt', function(){
        let entry = buildHealthEntry(
            mockService({ halted: false, haltInfo: null }),
            'client', { circuitState: 'open' }, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(healthEntryDegraded(entry), true, 'the pre-existing signal is untouched');
    });

    it('leaves the server-mode row shape alone (no halt fields, poller count preserved)', function(){
        let svc = {
            getPoller: () => ({ pollErrorCount: 3 }),
            getClientSyncState: () => { throw new Error('server mode must not consult client state'); }
        };

        let entry = buildHealthEntry(svc, 'server', HEALTHY_DB, 'bitcoin', 'mainnet', 'indexer');

        assert.strictEqual(entry.poll_error_count, 3);
        assert.strictEqual('halted' in entry, false, 'a server publishes no client halt fields');
        assert.strictEqual(healthEntryDegraded(entry), true, 'a failing poll streak still degrades');
    });
});
