'use strict';

// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Per-repo coin-registry conformance guard. The coin registry (BTC/LTC/DOGE +
// index.js + consensus_pin.js) is CONSENSUS-CRITICAL and vendored byte-identically
// from canonical xchain-hub/src/coins into multiple consumer repos. A consumer-only
// edit, a coin file and consensus_pin.js changed together in one repo, stays
// internally consistent, so only a byte-identity check against the canonical hub
// catches that repo forking from it. This guard therefore runs in this repo's own
// suite, rather than only in the hub's, and asserts both:
//   1. CONFORMANCE - the vendored pin equals the vendored files' consensusHash
//      (catches a pin/coin edit that was not made in lockstep).
//   2. IDENTITY    - every vendored file is byte-identical to the canonical
//      xchain-hub copy (catches any consumer-only edit, even a consistent one).
// When the sibling xchain-hub checkout is absent (standalone deploy), the
// identity tier skips rather than fails, matching ConsensusPrimitiveConformance;
// set XCHAIN_REQUIRE_SIBLINGS=1 in CI
// (with the sibling checked out, or XCHAIN_HUB_DIR pointed at it) so a missing
// sibling hard-fails instead of green-by-skip.

const assert = require('assert');
const fs     = require('fs');
const path   = require('path');
const { siblingCheckout, skipOrFail } = require('../helpers/sibling_checkout.js');

const coins = require('../../src/coins');
const { CONSENSUS_CONFIG_PIN } = require('../../src/coins/consensus_pin.js');

const LOCAL_COINS_DIR = path.join(__dirname, '..', '..', 'src', 'coins');
const HUB_DIR   = process.env.XCHAIN_HUB_DIR || path.join(__dirname, '../../../xchain-hub');
const CANON_DIR = path.join(HUB_DIR, 'src', 'coins');

// Keep in lockstep with FILES in xchain-hub/bin/sync-coins.sh.
const VENDORED_FILES = ['BTC.js', 'LTC.js', 'DOGE.js', 'index.js', 'consensus_pin.js'];

describe('coin-registry conformance (vendored copy) @regression', function(){

    describe('pin == consensusHash over the vendored files', function(){
        for(const net of coins.NETWORKS){
            const pin = CONSENSUS_CONFIG_PIN[net];
            for(const tick of coins.ALLOWED_COINS){
                it(`${tick}/${net} vendored pin matches the vendored consensusHash`, function(){
                    assert.ok(pin && typeof pin === 'object', `${net} consensus pin is not armed`);
                    // Require every coin pinned on an armed network, as the canonical hub pin test does.
                    assert.ok(pin[tick], `${tick}/${net} has no pin on an armed network; every ALLOWED_COINS coin must be pinned`);
                    assert.strictEqual(coins.consensusHash(tick, net), String(pin[tick]).toLowerCase());
                });
            }
        }
        it('mainnet pins cover every shipped coin', function(){
            assert.ok(CONSENSUS_CONFIG_PIN.mainnet, 'mainnet consensus pin is not armed');
            assert.deepStrictEqual(Object.keys(CONSENSUS_CONFIG_PIN.mainnet).sort(), coins.ALLOWED_COINS.slice().sort());
        });
        it('verifyConsensusPin passes for every network on the vendored bundle', function(){
            for(const net of coins.NETWORKS)
                assert.deepStrictEqual(coins.verifyConsensusPin(net), { ok: true, skipped: false });
        });
    });

    describe('byte-identity to canonical xchain-hub/src/coins', function(){
        before(function(){
            const verdict = siblingCheckout(__dirname, CANON_DIR);
            skipOrFail(this, verdict, 'the canonical xchain-hub coins byte-identity guard');
        });

        VENDORED_FILES.forEach(function(f){
            it(f + ' is byte-identical to the canonical xchain-hub copy', function(){
                const local = fs.readFileSync(path.join(LOCAL_COINS_DIR, f), 'utf8');
                const canon = fs.readFileSync(path.join(CANON_DIR, f), 'utf8');
                assert.strictEqual(local, canon,
                    f + ' drifted from canonical xchain-hub/src/coins; run xchain-hub/bin/sync-coins.sh to resync');
            });
        });
    });
});
