/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { SCHEMA_VERSION } = require('../../../src/schema/version');
const replicaStats = require('../../../src/stats/engine.js');
const {
    SOURCE_ROOT, sourceStats, requireEquivalenceVenue
} = require('./replica_equivalence.test/helpers/equivalence_venue');
const { assertEquivalent, assertFixtureCoverage, assertMismatchRejected, buildLive, buildCatchUp, rollbackThroughClient } = require('./replica_equivalence.test/helpers/equivalence_builds');

describe('replica stats equivalence @regression @tier1', function(){
    this.timeout(60000);

    it('matches source live, replica live, catch-up and rollback builds', async function(){
        if(!requireEquivalenceVenue(this)) return;
        const source30 = await buildLive(sourceStats, false, 30);
        const replicaLive = await buildLive(replicaStats, true, 30);
        const catchUp = await buildCatchUp();
        const rolled = await buildLive(replicaStats, true, 30);
        const source20 = await buildLive(sourceStats, false, 20);
        try {
            assertFixtureCoverage(source30);
            assertEquivalent(source30, replicaLive, 'replica live');
            assertEquivalent(source30, catchUp, 'replica catch-up');
            assertMismatchRejected(source30, replicaLive);

            await rollbackThroughClient(rolled);
            assertEquivalent(source20, rolled, 'replica rollback');
        } finally {
            source30.close();
            replicaLive.close();
            catchUp.close();
            rolled.close();
            source20.close();
        }
    });

    it('uses the current indexer schema and a distinct source engine', function(){
        if(!requireEquivalenceVenue(this)) return;
        assert.notStrictEqual(sourceStats, replicaStats);
        assert.strictEqual(path.dirname(require.resolve(path.join(SOURCE_ROOT, 'stats', 'engine.js'))),
            fs.realpathSync(path.join(SOURCE_ROOT, 'stats')));
        assert.ok(Number.isInteger(SCHEMA_VERSION.indexer));
    });
});
