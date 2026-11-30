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

describe('TransparencyLog block identity block_time', function(){
    const hashes = {
        ledger_hash: 'ledger',
        actions_hash: 'actions',
        contract_hash: 'contracts'
    };

    it('distinguishes equal hashes with different non-null block times', function(){
        const first = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000000 }, hashes));
        const second = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000001 }, hashes));

        assert.notStrictEqual(first, second);
        assert.strictEqual(TransparencyLog.sameIdentity(first, second), false);
    });

    it('matches a timed identity with a legacy row whose block time is null', function(){
        const timed = TransparencyLog.blockIdentity(Object.assign({ block_time: 1700000000 }, hashes));
        const legacy = TransparencyLog.blockIdentity(Object.assign({ block_time: null }, hashes));

        assert.strictEqual(legacy, 'ledger|actions|contracts');
        assert.strictEqual(TransparencyLog.sameIdentity(timed, legacy), true);
        assert.strictEqual(TransparencyLog.sameIdentity(legacy, timed), true);
    });
});
