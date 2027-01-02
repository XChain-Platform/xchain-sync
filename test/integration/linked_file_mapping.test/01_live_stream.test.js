// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Covers the linked row on the live stream, once per file and token. One part of linked_file_mapping.test.

const assert = require('assert');
const { registerLinkedFileHooks, block, issue, file, link, stream, assertSame, seedAndStream } = require('./helpers/linked_file_mapping_suite');

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    registerLinkedFileHooks();

    it('streams the row with the block of a link mined one block after the file', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await assertSame([[3, 1, 11]], 'later link');
    });

    it('keeps one row when the file and its link share a block', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await file(2, 1);
        await link(3, 1, 2, 1);
        const event = await stream(1);
        assert.strictEqual(event.data.mappings_files.length, 1);
        await assertSame([[2, 1, 11]], 'same block');
    });

    it('sends nothing extra for a block without a link', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await file(5, 4);
        const event = await stream(4);
        assert.strictEqual(event.data.mappings_files, undefined);
        assert.strictEqual(event.linked_files, undefined);
    });

    it('holds both rows when a later link ties the file to a second token', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await link(5, 4, 3, 2);
        await stream(4);
        await assertSame([[3, 1, 11], [3, 1, 12]], 'second token');
    });

    it('does not double the row when the same pair is linked twice', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await block(4);
        await link(5, 4, 1, 3);
        await stream(4);
        await assertSame([[3, 1, 11]], 'repeated link');
    });
});
