// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Covers the field the row travels in, foreign links and the query plan. One part of linked_file_mapping.test.

const assert = require('assert');
const { registerLinkedFileHooks, block, action, link, stream, assertSame, seedAndStream } = require('./helpers/linked_file_mapping_suite');

let source, writes;

function assignState(state) {
    ({ source, writes } = state);
}

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    registerLinkedFileHooks(assignState);

    it('keeps the linked row out of the rows a copy inserts as they are', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        const event = await stream(3);
        assert.strictEqual(event.data.mappings_files, undefined);
        assert.deepStrictEqual(event.linked_files.mappings_files.map(r => Number(r.action_index)), [3]);
    });

    it('sends no row for a link on another chain that names a local file number', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await writes('INSERT INTO index_coins (id, coin) VALUES (2, ?)', ['DOGE']);
        await block(4);
        for (const [index, coin1, coin2] of [[5, 2, 2], [6, 1, 2], [7, 2, 1]]) {
            await action(index, 4, 'LINK');
            await writes('INSERT INTO links (action_index, coin1_id, coin1_action_index, coin2_id, coin2_action_index, status_id) ' +
                'VALUES (?, ?, 3, ?, 1, 1)', [index, coin1, coin2]);
        }
        assert.strictEqual((await stream(4)).linked_files, undefined);
        await assertSame([[3, 1, 11]], 'foreign links');
    });

    it('answers the question from indexes, and runs no part of it once per row', async function () {
        const values = (n, row) => Array.from({ length: n }, (_, i) => row(i + 1)).join(',');
        await writes('INSERT INTO mappings_files (action_index, type_id, id) VALUES ' + values(5000, i => '(' + i + ',1,11)'), []);
        await writes('INSERT INTO links (action_index, coin1_id, coin1_action_index, coin2_id, coin2_action_index, status_id) VALUES ' +
            values(5000, i => '(' + (10000 + i) + ',1,' + i + ',1,1,1)'), []);
        await writes('ANALYZE TABLE links, mappings_files, index_coins', []);
        const explainer = { doQuery: (sql, args) => source.doQuery('EXPLAIN ' + sql, args, undefined, { rethrow: true }) };
        const ask = source.findLinkedFileMappingsBelow;
        for (const last of [14990, null]) {
            const plan = await ask.call(explainer, 14980, last, 14980, 'BTC');
            assert.deepStrictEqual(plan.filter(s => /DEPENDENT/.test(s.select_type)), []);
            assert.strictEqual(plan.find(s => s.table === 'm').key, 'action_index');
            assert.deepStrictEqual(plan.filter(s => s.table === 'l').map(s => s.type), ['range', 'range']);
        }
    });
});
