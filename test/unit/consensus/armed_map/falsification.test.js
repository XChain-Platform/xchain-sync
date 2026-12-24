'use strict';

// Copyright © 2025-2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC - https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// The claims v2 makes, each tested by breaking a copy of src/ and reading the
// value a fresh process computes there (design section 7, P4):
//   moves     when a committed height changes, or NOT-YET-PINNED becomes UNARMED
//   holds     under a comment, a reformat, a rename and a move
//   poisons   to UNREADABLE when a registry row vanishes
//   is caught by the completeness suite when a registry row is deleted
// Each case edits text that must exist, so a drifted anchor fails loudly
// instead of silently testing an unmodified tree.

const assert = require('assert');
const crypto = require('crypto');
const fs     = require('fs');
const os     = require('os');
const path   = require('path');
const { spawnSync } = require('child_process');
const { createRequire } = require('module');

const ROOT = path.join(__dirname, '../../../..');
const COMPLETENESS = 'test/unit/consensus/armed_map/completeness.test.js';
const runnerRequire = createRequire(__filename);
const NODE_MODULES = path.dirname(path.dirname(runnerRequire.resolve('mocha/package.json')));
const VENUE_ENV = { XC_ROLLCALL_REGTEST_ACTIVATION: 'armed', XC_ROLLCALL_GATES_REGTEST_ACTIVATION: 'armed' };
const SHARED_ROW_FILES = ['shared_rows.js', 'shared_rows_1.js', 'shared_rows_2.js',
    'shared_rows_3.js', 'shared_rows_4.js', 'shared_rows_5.js', 'shared_rows_6.js'];
const INDEXER_CANONICAL_BLOBS = {
    'shared_rows.js':   '68049ca46793eef7c62b53a6297e80f2ea410300',
    'shared_rows_1.js': '74f9b3d2fe630209f61a202a185076c8b9bbee31',
    'shared_rows_2.js': 'a122154e5c35f5d0c93a66d0d4fbad4105ffb96a',
    'shared_rows_3.js': '5b175c89a5663d0cba3eea7277efdb3bd5e29455',
    'shared_rows_4.js': 'd93c0a052a855ee5f94218722001767f8e22dbd7',
    'shared_rows_5.js': 'ad101fc1ff6a2ce00b43686dc40a116f2ad16821',
    'shared_rows_6.js': '0dab44050b65eec4cbebec7b988dc358c6230b35',
};
const INDEXER_CANONICAL_SHA256 = {
    'shared_rows.js':   'f76b237d538fe519e51c83501c5568ca113e715a709c33dea641998b4a1d1845',
    'shared_rows_1.js': '9f5e50407eb9e3a13785c7f15e716e50849fdff1be853ed3080904e1d90e7267',
    'shared_rows_2.js': 'f9a773b6b9b343b9774bc13bd9a4d62c08235a9bec1e1511bb423ef4aa6a54c4',
    'shared_rows_3.js': '383eb2c9428da240376f2c2045f327fa606f64754a70bab3d5d759ba5e6b3c84',
    'shared_rows_4.js': '08ac0daf9b23d58149f066f4e1ee7817ab3a4237f44a2ced6c42e1d30a359356',
    'shared_rows_5.js': '44da78ffde884081eaa3ab5b7a388d66ef537c988210b31ff46e7158cad4bb35',
    'shared_rows_6.js': '7527dd0dd38ba390144f3cfc9880d5d3ece2058c498e942e3228ab863bb1ff01',
};

const READ_V2 = 'const r = require(process.argv[1]).computeArmedMapFingerprint();' +
    'process.stdout.write(JSON.stringify({ hex: r.hex, count: r.count, rows: r.rows, reason: r.reason }));';

const roots = [];

function cleanEnv(extra) {
    const env = { ...process.env, ...extra };
    delete env.NODE_PATH;
    return env;
}

/** A copy of src/ (and the completeness suite) with node_modules linked unless told not to. */
function tree({ nodeModules = true } = {}) {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'armed-map-v2-'));
    roots.push(root);
    fs.cpSync(path.join(ROOT, 'src'), path.join(root, 'src'), { recursive: true });
    fs.mkdirSync(path.join(root, path.dirname(COMPLETENESS)), { recursive: true });
    fs.copyFileSync(path.join(ROOT, COMPLETENESS), path.join(root, COMPLETENESS));
    if (nodeModules) fs.symlinkSync(NODE_MODULES, path.join(root, 'node_modules'), 'dir');
    return root;
}

function edit(root, rel, from, to) {
    const file = path.join(root, rel);
    const text = fs.readFileSync(file, 'utf8');
    assert.ok(text.includes(from), rel + ' no longer contains the anchor ' + JSON.stringify(from));
    fs.writeFileSync(file, text.replace(from, to));
}

function readV2(root, env) {
    const res = spawnSync(process.execPath, ['-e', READ_V2, path.join(root, 'src/consensus/armed_map/fingerprint.js')],
        { cwd: root, encoding: 'utf8', env: cleanEnv(env) });
    assert.strictEqual(res.status, 0, res.stderr);
    return JSON.parse(res.stdout);
}

function boot(root, rel) {
    return spawnSync(process.execPath, ['-e', 'require(process.argv[1])', path.join(root, rel)],
        { cwd: root, encoding: 'utf8', env: cleanEnv() });
}

function runCompleteness(root) {
    return spawnSync(process.execPath, [runnerRequire.resolve('mocha/bin/mocha.js'), '--no-config', '--timeout', '30000', COMPLETENESS],
        { cwd: root, encoding: 'utf8', env: cleanEnv() });
}

function indexerRoot() {
    return process.env.XCHAIN_INDEXER_SQL_PATH
        ? path.resolve(process.env.XCHAIN_INDEXER_SQL_PATH, '..', '..')
        : path.resolve(ROOT, '..', 'xchain-indexer');
}

function readIndexerCanonical(file) {
    const result = spawnSync('git', ['cat-file', 'blob', INDEXER_CANONICAL_BLOBS[file]],
        { cwd: indexerRoot(), encoding: null, env: cleanEnv() });
    if (result.status === 0) return result.stdout;
    return fs.readFileSync(path.join(indexerRoot(), 'src/protocol_changes', file));
}

const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex');

const movedRows = (a, b) => Object.keys({ ...a.rows, ...b.rows }).filter((k) => a.rows[k] !== b.rows[k]).sort();

let baseline;

// The unmodified tree's reading, taken once and shared by both blocks of the suite.
function readBaseline() {
    if (baseline) return;
    baseline = readV2(tree());
    assert.match(baseline.hex, /^[0-9a-f]{64}$/, baseline.reason);
}

function removeTrees() {
    for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
}

// Declared once per section under one title, so each callback stays under the 60-line
// function limit and the pinned suite titles do not move.
describe('armed map v2: falsification on temp trees', function () {
    this.timeout(120000);
    before(readBaseline);
    after(removeTrees);

    it('a copied tree reads the same v2 as this checkout, so the harness measures the real thing', function () {
        const { computeArmedMapFingerprint } = require(path.join(ROOT, 'src/consensus/armed_map/fingerprint'));
        assert.strictEqual(baseline.hex, computeArmedMapFingerprint().hex);
    });

    it('does not move under the regtest venue arming environment (no sync carrier reads it)', function () {
        assert.strictEqual(readV2(tree(), VENUE_ENV).hex, baseline.hex);
    });

    it('moves when one committed height changes, and names that row alone', function () {
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_2.js', '    testnet: 146000,', '    testnet: 146001,');
        const after = readV2(root);
        assert.notStrictEqual(after.hex, baseline.hex);
        assert.deepStrictEqual(movedRows(baseline, after), ['checkpoint_commitment_activation.CHECKPOINT_COMMITMENT_ACTIVATION']);
    });

    it('moves when a pinned testnet height reverts to NOT-YET-PINNED (null)', function () {
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_3.js', "    'BTC:testnet':  155001,", "    'BTC:testnet':  null,");
        const after = readV2(root);
        assert.notStrictEqual(after.hex, baseline.hex);
        assert.deepStrictEqual(movedRows(baseline, after), ['stake_weight_collation_activation.STAKE_WEIGHT_COLLATION_ACTIVATION']);
    });

    it('holds under a comment, a registry reformat, a carrier rename and a move', function () {
        const root = tree();
        fs.appendFileSync(path.join(root, 'src/consensus/state_hash.js'), '\n// a carrier comment\n');
        edit(root, 'src/consensus/gate_registry/shared_rows_2.js', '    testnet: 146000,', '    testnet:  146000,');
        fs.renameSync(path.join(root, 'src/consensus/gates/train_gate.js'), path.join(root, 'src/consensus/gates/rule_set_train.js'));
        fs.mkdirSync(path.join(root, 'src/activations'));
        fs.renameSync(path.join(root, 'src/consensus/gates/swq_source_cap_gate.js'),
            path.join(root, 'src/activations/swq_source_cap_gate.js'));
        assert.strictEqual(readV2(root).hex, baseline.hex);
    });
});

describe('armed map v2: falsification on temp trees', function () {
    this.timeout(120000);
    before(readBaseline);
    after(removeTrees);

    it('a deleted registry row makes boot throw, v2 UNREADABLE and the completeness suite red', function () {
        const control = runCompleteness(tree());
        assert.strictEqual(control.status, 0, 'the completeness suite must pass on an unmodified copy first: ' + control.stdout);
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_4.js',
            "addGate('swq_source_cap_activation.STAKE_WEIGHT_MAX_SOURCES', 'constant', 1000);\n", '');
        const failedBoot = boot(root, 'src/consensus/gates/swq_source_cap_gate.js');
        assert.notStrictEqual(failedBoot.status, 0, 'the shim booted with its registry row absent');
        assert.ok(failedBoot.stderr.includes('swq_source_cap_activation.STAKE_WEIGHT_MAX_SOURCES'), failedBoot.stderr);
        const after = readV2(root);
        assert.strictEqual(after.hex, 'UNREADABLE');
        assert.ok(after.reason.includes('swq_source_cap_activation.STAKE_WEIGHT_MAX_SOURCES'), after.reason);
        const red = runCompleteness(root);
        assert.notStrictEqual(red.status, 0, 'completeness stayed green with a row deleted');
        assert.ok(red.stdout.includes('swq_source_cap_activation.STAKE_WEIGHT_MAX_SOURCES'), red.stdout);
    });

    it('a shared row outside sync membership does not move the sync fingerprint', function () {
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_1.js',
            "addGate('anchor_reward_activation.ANCHOR_REWARD_AMOUNT', 'constant', '10.00000000');",
            "addGate('anchor_reward_activation.ANCHOR_REWARD_AMOUNT', 'constant', '10.00000001');");
        const after = readV2(root);
        assert.strictEqual(after.hex, baseline.hex);
    });

    it('arming the archive roll-call presence testnet sentinel does not move the sync fingerprint', function () {
        // Follow-forward verifies state_checkpoints against the full oracle_publish set and reads
        // no archive_publish set, so the row stays outside sync membership when a cut arms it.
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_5.js',
            "'height', { mainnet: 0, 'BTC:testnet': 158557, 'LTC:testnet': 4949697, 'DOGE:testnet': 68035864, testnet: UNARMED, regtest: 0 });\n// archive_section_verdict_activation",
            "'height', { mainnet: 0, 'BTC:testnet': 160000, 'LTC:testnet': 4949697, 'DOGE:testnet': 68035864, testnet: UNARMED, regtest: 0 });\n// archive_section_verdict_activation");
        const { get } = require(path.join(ROOT, 'src/consensus/gate_registry'));
        assert.strictEqual(get('archive_rollcall_presence_activation.ARCHIVE_ROLLCALL_PRESENCE_ACTIVATION')['BTC:testnet'],
            158557, 'the shipped row carries the v0.27.0 BTC:testnet height');
        const after = readV2(root);
        assert.strictEqual(after.hex, baseline.hex);
        assert.ok(!Object.keys(after.rows).some((k) => k.startsWith('archive_rollcall_presence_activation.')));
    });

    it('reads the same value without node_modules because every registry row is local data', function () {
        assert.strictEqual(readV2(tree({ nodeModules: false })).hex, baseline.hex);
    });
});

describe('armed map v2: falsification on temp trees', function () {
    this.timeout(120000);
    before(readBaseline);
    after(removeTrees);

    it('arming the checkpoint supersede testnet sentinel moves the sync fingerprint and names that row alone', function () {
        // checkpoint.js reads the row to decide whether a checkpoint carries the SUPERSEDE suffix,
        // so a cut that arms it changes which checkpoints this replica accepts.
        const root = tree();
        edit(root, 'src/consensus/gate_registry/shared_rows_5.js',
            "addGate('checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION', 'height', { mainnet: 0, 'BTC:testnet': 158557,",
            "addGate('checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION', 'height', { mainnet: 0, 'BTC:testnet': 160000,");
        const { get } = require(path.join(ROOT, 'src/consensus/gate_registry'));
        assert.strictEqual(get('checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION')['BTC:testnet'],
            158557, 'the shipped row carries the v0.27.0 BTC:testnet height');
        const after = readV2(root);
        assert.notStrictEqual(after.hex, baseline.hex);
        assert.deepStrictEqual(movedRows(baseline, after), ['checkpoint_supersede_activation.CHECKPOINT_SUPERSEDE_ACTIVATION']);
    });
});

describe('armed map v2: falsification on temp trees', function () {
    it('pins all seven shared row files to the indexer canonical byte digests', function () {
        for (const file of SHARED_ROW_FILES) {
            const copy = fs.readFileSync(path.join(ROOT, 'src/consensus/gate_registry', file));
            assert.strictEqual(sha256(copy), INDEXER_CANONICAL_SHA256[file], file);
            const falsified = Buffer.from(copy);
            falsified[falsified.length - 1] ^= 1;
            assert.notStrictEqual(sha256(falsified), INDEXER_CANONICAL_SHA256[file], file);
        }
    });

    it('keeps all seven shared row files byte-identical to the indexer canonical blobs', function () {
        assert.ok(fs.existsSync(indexerRoot()), 'xchain-indexer checkout is required');
        for (const file of SHARED_ROW_FILES) {
            const canonical = readIndexerCanonical(file);
            const copy = fs.readFileSync(path.join(ROOT, 'src/consensus/gate_registry', file));
            assert.strictEqual(sha256(canonical), INDEXER_CANONICAL_SHA256[file], file);
            assert.ok(copy.equals(canonical), file + ' drifted from the indexer canonical');
        }
    });
});
