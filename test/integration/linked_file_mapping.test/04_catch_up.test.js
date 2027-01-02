// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Covers a catch-up snapshot and a fresh copy. One part of linked_file_mapping.test.

const assert = require('assert');
const { registerLinkedFileHooks, block, issue, file, link, catchUp, assertSame, seedAndStream } = require('./helpers/linked_file_mapping_suite');

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    registerLinkedFileHooks();

    it('carries the row in a catch-up that starts after the file block', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await block(4);
        await file(5, 4);
        await link(6, 4, 5, 2);
        const payload = await catchUp(3);
        assert.deepStrictEqual(payload.tables.mappings_files.map(r => Number(r.action_index)), [5], 'ordinary rows');
        assert.deepStrictEqual(payload.linked_files.mappings_files.map(r => Number(r.action_index)), [3], 'linked rows');
        await assertSame([[3, 1, 11], [5, 1, 12]], 'catch-up');
    });

    it('gives a fresh copy every row once', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await block(2);
        await file(2, 2);
        await block(3);
        await link(3, 3, 2, 1);
        await catchUp(0);
        await assertSame([[2, 1, 11]], 'fresh copy');
    });
});
