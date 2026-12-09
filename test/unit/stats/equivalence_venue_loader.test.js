/*
 * Copyright (c) 2025-2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

'use strict';

const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawnSync } = require('child_process');

const HELPER = path.join(__dirname, 'replica_equivalence.test', 'helpers', 'equivalence_venue.js');
const HELPER_SOURCE = fs.readFileSync(HELPER, 'utf8');
const LOAD = `
const venue = require(process.argv[1]);
process.stdout.write(JSON.stringify({
    SQL_DIR: venue.SQL_DIR,
    SOURCE_ROOT: venue.SOURCE_ROOT,
    available: venue.EQUIVALENCE_AVAILABLE,
    unavailable: venue.EQUIVALENCE_UNAVAILABLE_REASON
}));`;
const CHECK_SKIP = `
const venue = require(process.argv[1]);
let skipped = false;
const context = { test: { title: 'fixture equivalence' }, skip(){ skipped = true; } };
venue.requireEquivalenceVenue(context);
process.stdout.write(JSON.stringify({ skipped, title: context.test.title }));`;
const CHECK_REQUIRED = `
const venue = require(process.argv[1]);
venue.requireEquivalenceVenue({ test: { title: 'fixture equivalence' }, skip(){} });`;

function fixture(withSibling){
    const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'xchain-sync-equivalence-')));
    const helper = path.join(root, 'xchain-sync', 'test', 'unit', 'stats',
        'replica_equivalence.test', 'helpers', 'equivalence_venue.js');
    fs.mkdirSync(path.dirname(helper), { recursive: true });
    fs.writeFileSync(helper, HELPER_SOURCE);
    if(withSibling){
        const source = path.join(root, 'xchain-indexer', 'src');
        fs.mkdirSync(path.join(source, 'sql'), { recursive: true });
        fs.mkdirSync(path.join(source, 'stats'), { recursive: true });
        fs.writeFileSync(path.join(source, 'stats', 'engine.js'), 'module.exports = { fixture: true };\n');
    }
    return { root, helper };
}

function childEnv(required, extra){
    const child = { ...process.env };
    delete child.XCHAIN_INDEXER_SQL_PATH;
    if(required) child.XCHAIN_REQUIRE_SIBLINGS = '1';
    else delete child.XCHAIN_REQUIRE_SIBLINGS;
    return Object.assign(child, extra);
}

function run(script, helper, required = false, extra = {}){
    return spawnSync(process.execPath, ['-e', script, helper], {
        encoding: 'utf8', env: childEnv(required, extra)
    });
}

describe('replica equivalence venue loader', function(){
    it('loads with the sibling SQL directory when the environment path is unset', function(){
        const venue = fixture(true);
        const result = run(LOAD, venue.helper);
        assert.strictEqual(result.status, 0, result.stderr);
        const loaded = JSON.parse(result.stdout);
        assert.strictEqual(loaded.SQL_DIR, path.join(venue.root, 'xchain-indexer', 'src', 'sql'));
        assert.strictEqual(loaded.SOURCE_ROOT, path.join(venue.root, 'xchain-indexer', 'src'));
        assert.strictEqual(loaded.available, true);
        assert.strictEqual(loaded.unavailable, null);
    });

    it('prefers an explicit SQL directory over the sibling default', function(){
        const venue = fixture(true);
        const configured = path.join(venue.root, 'configured-sql');
        fs.mkdirSync(configured);
        const result = run(LOAD, venue.helper, false, { XCHAIN_INDEXER_SQL_PATH: configured });
        assert.strictEqual(result.status, 0, result.stderr);
        assert.strictEqual(JSON.parse(result.stdout).SQL_DIR, configured);
    });

    it('loads and names the skipped dependency when the sibling is missing', function(){
        const venue = fixture(false);
        const result = run(CHECK_SKIP, venue.helper);
        assert.strictEqual(result.status, 0, result.stderr);
        const checked = JSON.parse(result.stdout);
        const sqlDir = path.join(venue.root, 'xchain-indexer', 'src', 'sql');
        assert.strictEqual(checked.skipped, true);
        assert.match(checked.title, /skipped:/);
        assert.ok(checked.title.includes(sqlDir), checked.title);
    });

    it('fails in the availability guard when the missing sibling is required', function(){
        const venue = fixture(false);
        const result = run(CHECK_REQUIRED, venue.helper, true);
        const sqlDir = path.join(venue.root, 'xchain-indexer', 'src', 'sql');
        assert.notStrictEqual(result.status, 0);
        assert.match(result.stderr, /XCHAIN_REQUIRE_SIBLINGS=1/);
        assert.ok(result.stderr.includes(sqlDir), result.stderr);
    });
});
