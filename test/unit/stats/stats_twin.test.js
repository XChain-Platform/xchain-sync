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

const assert = require('assert');
const childProcess = require('child_process');
const fs = require('fs');
const module_ = require('module');
const path = require('path');
const { siblingCheckout } = require('../../helpers/sibling_checkout');

const SYNC_STATS = path.resolve(__dirname, '../../../src/stats');
const SYNC_DB_STATS = path.resolve(__dirname, '../../../src/db/stats');
const BUILT_INS = new Set(module_.builtinModules.map(name => name.replace(/^node:/, '')));

function indexerStatsPath() {
    return process.env.XCHAIN_INDEXER_SQL_PATH
        ? path.resolve(process.env.XCHAIN_INDEXER_SQL_PATH, '..', 'stats')
        : '../../../../xchain-indexer/src/stats';
}

function listFiles(directory) {
    const files = [];
    function visit(current) {
        for(const entry of fs.readdirSync(current, { withFileTypes: true })) {
            const absolute = path.join(current, entry.name);
            if(entry.isDirectory()) visit(absolute);
            else if(entry.isFile()) files.push(path.relative(directory, absolute).split(path.sep).join('/'));
        }
    }
    visit(directory);
    return files.sort();
}

function readDirectory(directory) {
    return new Map(listFiles(directory).map(file => [file, fs.readFileSync(path.join(directory, file))]));
}

function runGit(args) {
    return childProcess.execFileSync('git', args);
}

function readIndexerStats(verdict, git = runGit) {
    if(verdict.usable) return readDirectory(verdict.path);

    const indexerRoot = path.resolve(verdict.path, '../..');
    assert.ok(fs.existsSync(indexerRoot), verdict.reason);
    const names = git(['-C', indexerRoot, 'ls-tree', '-r', '--name-only', 'origin/develop', 'src/stats'])
        .toString('utf8').split('\n').filter(Boolean);
    assert.ok(names.length > 0, verdict.reason);
    return new Map(names.map(name => [
        path.posix.relative('src/stats', name),
        git(['-C', indexerRoot, 'show', 'origin/develop:' + name]),
    ]));
}

function isBuiltIn(request) {
    return BUILT_INS.has(request.replace(/^node:/, ''));
}

function assertLocalRequires(directory, file, source, allowedOutside = new Set()) {
    const absolute = path.join(directory, file);
    const literal = /\brequire\s*\(\s*(['"])([^'"]+)\1\s*\)/g;
    let literalCount = 0;
    let match;
    while((match = literal.exec(source)) !== null) {
        literalCount += 1;
        const request = match[2];
        if(isBuiltIn(request)) continue;
        assert.ok(request.startsWith('.'), file + ' requires non-built-in module ' + request);
        const resolved = path.resolve(path.dirname(absolute), request);
        const relative = path.relative(directory, resolved);
        assert.ok(allowedOutside.has(request) ||
            (relative !== '..' && !relative.startsWith('..' + path.sep) && !path.isAbsolute(relative)),
            file + ' requires outside src/stats: ' + request);
        assert.ok(fs.existsSync(resolved) || fs.existsSync(resolved + '.js'),
            file + ' requires missing stats module ' + request);
    }

    const requireCount = (source.match(/\brequire\s*\(/g) || []).length;
    const familyLoads = (source.match(
        /\brequire\s*\(\s*path\.join\(\s*directory\s*,\s*file\s*\)\s*\)/g
    ) || []).length;
    if(familyLoads > 0) {
        assert.match(source, /const directory = path\.join\(__dirname, ['"]families['"]\);/,
            file + ' must keep dynamic family loads inside src/stats');
    }
    assert.strictEqual(requireCount, literalCount + familyLoads,
        file + ' has an unverified dynamic require');
}

function canonicalEngine(source) {
    return source
        .replace("const { statsBackfillMsFromEnv, statsBackfillBatchFromEnv } = require('../config.js');\n", '')
        .replace('statsBackfillMsFromEnv()', 'process.env.XCHAIN_STATS_BACKFILL_MS')
        .replace('statsBackfillBatchFromEnv()', 'process.env.XCHAIN_STATS_BACKFILL_BATCH');
}

describe('stats engine twin', function () {
    it('keeps the xchain-indexer canonical implementation behind the db layer', function () {
        const verdict = siblingCheckout(__dirname, indexerStatsPath());
        const syncFiles = listFiles(SYNC_STATS);
        const dbFiles = listFiles(SYNC_DB_STATS);
        const indexerFiles = readIndexerStats(verdict);
        const canonicalFiles = Array.from(indexerFiles.keys()).sort();
        const message = 'stats engine drifted; re-vendor src/stats byte-for-byte because the indexer copy is canonical';

        assert.deepStrictEqual(syncFiles, canonicalFiles, message);
        assert.deepStrictEqual(dbFiles, canonicalFiles.filter(file => file !== 'engine.js'), message);
        for(const file of dbFiles) {
            assert.ok(fs.readFileSync(path.join(SYNC_DB_STATS, file)).equals(indexerFiles.get(file)),
                'db/' + file + ': ' + message);
            const wrapper = fs.readFileSync(path.join(SYNC_STATS, file), 'utf8');
            assert.match(wrapper, /module\.exports = require\(['"](?:\.\.\/)+db\/stats\//,
                file + ': stats compatibility module does not delegate to the db layer');
        }
        const engine = fs.readFileSync(path.join(SYNC_STATS, 'engine.js'), 'utf8');
        assert.strictEqual(canonicalEngine(engine), indexerFiles.get('engine.js').toString('utf8'),
            'engine.js: ' + message);
    });
});

describe('stats engine twin fallback', function () {
    it('reads origin/develop blobs when the sibling working tree has no stats', function () {
        const root = path.resolve(__dirname, '../../..');
        const verdict = { usable: false, path: path.join(root, 'src/absent_stats'), reason: 'sibling path absent' };
        const calls = [];
        const files = readIndexerStats(verdict, args => {
            calls.push(args);
            if(args[2] === 'ls-tree') return Buffer.from('src/stats/engine.js\nsrc/stats/families/token.js\n');
            return Buffer.from(args[3]);
        });

        assert.deepStrictEqual(calls, [
            ['-C', root, 'ls-tree', '-r', '--name-only', 'origin/develop', 'src/stats'],
            ['-C', root, 'show', 'origin/develop:src/stats/engine.js'],
            ['-C', root, 'show', 'origin/develop:src/stats/families/token.js'],
        ]);
        assert.deepStrictEqual(Array.from(files), [
            ['engine.js', Buffer.from('origin/develop:src/stats/engine.js')],
            ['families/token.js', Buffer.from('origin/develop:src/stats/families/token.js')],
        ]);
    });

    it('refuses when neither the working tree nor origin/develop resolves', function () {
        const root = path.resolve(__dirname, '../../..');
        const verdict = { usable: false, path: path.join(root, 'src/absent_stats'), reason: 'sibling path absent' };
        assert.throws(() => readIndexerStats(verdict, () => Buffer.alloc(0)), /sibling path absent/);

        const missing = { ...verdict, path: path.join(root, 'absent_checkout/src/stats') };
        assert.throws(() => readIndexerStats(missing, () => assert.fail('git must not run')), /sibling path absent/);
    });

    it('is self-contained and uses only strict database reads', function () {
        for(const file of listFiles(SYNC_DB_STATS)) {
            const source = fs.readFileSync(path.join(SYNC_DB_STATS, file), 'utf8');
            assertLocalRequires(SYNC_DB_STATS, file, source);
            assert.ok(!/\.\s*doQuery\s*\(/.test(source),
                file + ' calls doQuery(); shared stats modules must use doQueryStrict()');
        }
        const engine = fs.readFileSync(path.join(SYNC_STATS, 'engine.js'), 'utf8');
        assertLocalRequires(SYNC_STATS, 'engine.js', engine, new Set(['../config.js']));
    });
});
