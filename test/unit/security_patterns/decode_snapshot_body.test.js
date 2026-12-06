/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 ********************************************************************/

const assert = require('node:assert');
const zlib = require('node:zlib');
const ClientSync = require('../../../src/client/sync');

describe('snapshot body inflate cap @regression', function(){
    it('passes plain and valid bounded bodies through the decoder', function(){
        const plain = Buffer.from('{"ok":true}');
        assert.strictEqual(ClientSync.decodeSnapshotBody(plain, 1024, 'source'), plain);
        assert.deepStrictEqual(ClientSync.decodeSnapshotBody(zlib.gzipSync(plain), 1024, 'source'), plain);
    });

    it('returns corrupt gzip bytes for the existing JSON error path', function(){
        const corrupt = Buffer.from([0x1f, 0x8b, 0x01]);
        assert.strictEqual(ClientSync.decodeSnapshotBody(corrupt, 1024, 'source'), corrupt);
    });

    it('rejects expansion above the configured cap as a source fault', function(){
        const compressed = zlib.gzipSync(Buffer.alloc(1024 * 1024));
        assert.throws(
            () => ClientSync.decodeSnapshotBody(compressed, 1024, 'source-a'),
            error => error.code === 'ERR_SNAPSHOT_INFLATE_TOO_LARGE' &&
                !error.message.includes('maxContentLength') && error.message.includes('source-a')
        );
    });
});
