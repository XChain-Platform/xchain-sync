// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Pins which subscribers the field with the linked rows reaches.

const assert = require('assert');
const sinon = require('sinon');
const BlockBroadcaster = require('../../../src/server/block_broadcaster');
const { OLDER } = require('./helpers/linked_file_rows_suite');

describe('linked file rows @regression', function () {

    afterEach(function () { sinon.restore(); });

    describe('the broadcast', function () {
        const messages = (mode) => {
            const caster = new BlockBroadcaster({});
            const ws = { readyState: 1, _syncMode: mode, sent: [], send(m) { this.sent.push(JSON.parse(m)); } };
            caster.subscribers.set(caster.key('bitcoin', 'regtest', 'indexer'), new Set([ws]));
            caster.broadcast('bitcoin', 'regtest', { type: 'block', dbType: 'indexer', block_index: 5,
                data: { blocks: [{ block_index: 5 }] }, linked_files: { mappings_files: OLDER } }, new Set(['blocks']));
            return ws.sent;
        };

        it('sends the field to a full subscriber', function () {
            assert.deepStrictEqual(messages('full')[0].linked_files, { mappings_files: OLDER });
        });

        it('leaves the field out for an infra-only subscriber', function () {
            assert.strictEqual('linked_files' in messages('infra-only')[0], false);
        });
    });
});
