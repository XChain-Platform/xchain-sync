// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Covers a copy that missed the row before it was updated. One part of linked_file_mapping.test.

const assert = require('assert');
const sinon = require('sinon');
const axios = require('axios');
const ClientSync = require('../../../src/client/sync');
const { encodeTables } = require('../../../src/util/wire_codec');
const { testDb, wire, registerLinkedFileHooks, block, link, rowsOf, assertSame, seedAndStream } = require('./helpers/linked_file_mapping_suite');

let source, replica, poller, builder, applier, rollback;

function assignState(state) {
    ({ source, replica, poller, builder, applier, rollback } = state);
}

// A client at the source tip whose status and repair reads are answered by the
// real count query and the real snapshot route body of the source.
function repairingClient(tip) {
    const sync = new ClientSync('bitcoin', 'regtest', replica, applier, rollback, null,
        { SYNC_SOURCES: 'http://source', COMPLETENESS_CHECK_INTERVAL: 1, SNAPSHOT_MAX_CONTENT: 1e8 },
        testDb.util);
    sync.lastAppliedBlock = tip;
    sinon.stub(axios, 'get').callsFake(async (url) => {
        if (url.includes('/status/'))
            return { data: { block_height: tip, table_counts_height: tip,
                table_counts: { mappings_files: await source.getTableCount('mappings_files') } } };
        const res = await runRepairRoute(url.split('/').pop());
        if (res.status === 200) return { data: res.body };
        throw Object.assign(new Error('HTTP ' + res.status), { response: { status: res.status, data: res.body } });
    });
    return sync;
}

async function runRepairRoute(table) {
    const { PassThrough } = require('stream');
    const zlib = require('zlib');
    const res = new PassThrough();
    const out = { status: 200, body: null };
    res.setHeader = () => {};
    res.status = (code) => { out.status = code; return res; };
    res.json = (body) => { out.body = Buffer.from(JSON.stringify(body)); return res; };
    const chunks = [];
    res.on('data', c => chunks.push(c));
    const ended = new Promise(resolve => res.on('end', resolve));
    await builder.streamRepairTable(source, table, res);
    if (out.body === null) {
        await ended;
        out.body = zlib.gunzipSync(Buffer.concat(chunks));
    }
    return out;
}

async function sweep(sync, tip) {
    sync._lastCompletenessSweepAt = 0;
    await sync.maybeVerifyCompleteness('http://source', tip);
}

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    registerLinkedFileHooks(assignState);

    it('repairs a copy that missed the row before the update on its second sweep', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        // What a source without the link channel sent for block 3.
        const payload = await poller.buildBlockPayload(3);
        delete payload.linked_files;
        await applier.applyBlock(wire({ ...payload, data: encodeTables(payload.data) }));
        assert.deepStrictEqual(await rowsOf(replica), [], 'the copy starts without the row');

        const sync = repairingClient(3);
        try {
            await sweep(sync, 3);
            assert.deepStrictEqual(await rowsOf(replica), [], 'a first sighting is only recorded');
            await sweep(sync, 3);
            await assertSame([[3, 1, 11]], 'second sweep');
        } finally {
            axios.get.restore();
        }
    });
});
