// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Covers a source ahead of the stream and blocks that are taken back. One part of linked_file_mapping.test.

const assert = require('assert');
const {
    registerLinkedFileHooks, block, issue, file, link, takeBackSource, stream, rowsOf, assertSame, seedAndStream
} = require('./helpers/linked_file_mapping_suite');

let source, replica, rollback;

function assignState(state) {
    ({ source, replica, rollback } = state);
}

describe('Integration: a file linked in a later block reaches the replica @regression', function () {
    this.timeout(120000);
    registerLinkedFileHooks(assignState);

    it('does not double the row when the source is ahead of the streamed block', async function () {
        await block(1);
        await issue(1, 1, 'ALPHA');
        await block(2);
        await file(2, 2);
        await block(3);
        await link(3, 3, 2, 1);
        for (const height of [1, 2, 3]) await stream(height);
        await assertSame([[2, 1, 11]], 'lagging stream');
    });

    it('ends equal when the link block is taken back and the link is mined again', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await takeBackSource(3);
        await rollback.rollback(3);
        assert.deepStrictEqual(await rowsOf(replica), await rowsOf(source), 'after the block was taken back');
        await block(3);
        await stream(3);
        await block(4);
        await link(4, 4, 3, 1);
        await stream(4);
        await assertSame([[3, 1, 11]], 'mined again');
    });

    it('ends equal when the file block is taken back together with the link', async function () {
        await seedAndStream();
        await block(3);
        await link(4, 3, 3, 1);
        await stream(3);
        await takeBackSource(2);
        await rollback.rollback(2);
        await assertSame([], 'file taken back');
        await block(2);
        await issue(3, 2, 'BETA');
        await stream(2);
        await block(3);
        await file(4, 3);
        await link(5, 3, 4, 2);
        await stream(3);
        await assertSame([[4, 1, 12]], 'file mined again');
    });
});
