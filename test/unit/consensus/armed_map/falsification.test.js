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
    'shared_rows_3.js', 'shared_rows_4.js', 'shared_rows_5.js'];
const INDEXER_CANONICAL_BLOBS = {
    'shared_rows.js':   'e4a16bc6e121ae1aa14a52788ecb836fd4c4cce6',
    'shared_rows_1.js': '29e1b14dc773ad990f64b726f45ce3dbc8d37856',
    'shared_rows_2.js': '3b64f30db7e398042aa1581e78b7c82a1767a94b',
    'shared_rows_3.js': 'a6aa94201c28de0c84c7204f8cfcce7d4fbe57ce',
    'shared_rows_4.js': 'd9c1bdebc113bb8ae2bfa815b20cad8062a51e13',
    'shared_rows_5.js': 'b5347af8ff6337db485dca7c884ca3517ba5a302',
};
const INDEXER_CANONICAL_SHA256 = {
    'shared_rows.js':   'a834741de0cc8e04350fcc0ecd1b8376ede2cc5c730a486ee56ce9067d573f71',
    'shared_rows_1.js': 'f1c289c7c66baa1a93112993103945e6021733cbb756962b9be14dab79029b9c',
    'shared_rows_2.js': 'f26cf83f287e693f91a716f6db9af49b4df99a93c3ef054b26338252f21a69d3',
    'shared_rows_3.js': 'b2ad3a5c7e8fd648f4870ddfd4385847f834aada7999bf8807d3def7ae8ddd06',
    'shared_rows_4.js': '02db362315362c5aacc615bee5641346c5b40eca65fdb969357f39128c32819d',
    'shared_rows_5.js': '6474143db2aff11397013fd82ed8ccb12ca234e04a57bcecbb736bb2f680dd89',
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
    it('pins all six shared row files to the indexer canonical byte digests', function () {
        for (const file of SHARED_ROW_FILES) {
            const copy = fs.readFileSync(path.join(ROOT, 'src/consensus/gate_registry', file));
            assert.strictEqual(sha256(copy), INDEXER_CANONICAL_SHA256[file], file);
            const falsified = Buffer.from(copy);
            falsified[falsified.length - 1] ^= 1;
            assert.notStrictEqual(sha256(falsified), INDEXER_CANONICAL_SHA256[file], file);
        }
    });

    it('keeps all six shared row files byte-identical to the indexer canonical blobs', function () {
        assert.ok(fs.existsSync(indexerRoot()), 'xchain-indexer checkout is required');
        for (const file of SHARED_ROW_FILES) {
            const canonical = readIndexerCanonical(file);
            const copy = fs.readFileSync(path.join(ROOT, 'src/consensus/gate_registry', file));
            assert.strictEqual(sha256(canonical), INDEXER_CANONICAL_SHA256[file], file);
            assert.ok(copy.equals(canonical), file + ' drifted from the indexer canonical');
        }
    });
});
