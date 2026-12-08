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

function readIndexerStats(verdict) {
    if(verdict.usable) return readDirectory(verdict.path);

    const indexerRoot = path.resolve(verdict.path, '../..');
    assert.ok(fs.existsSync(indexerRoot), verdict.reason);
    let names = childProcess.execFileSync('git', [
        '-C', indexerRoot, 'ls-tree', '-r', '--name-only', 'origin/develop', 'src/stats',
    ], { encoding: 'utf8' }).trim().split('\n').filter(Boolean);
    if(!names.includes('src/stats/engine.js')) {
        names = Array.from(new Set(childProcess.execFileSync('git', [
            '-C', indexerRoot, 'log', '--all', '--name-only', '--format=', '--', 'src/stats',
        ], { encoding: 'utf8' }).trim().split('\n').filter(name => name.startsWith('src/stats/')))).sort();
        return new Map(names.map(name => {
            const commit = childProcess.execFileSync('git', [
                '-C', indexerRoot, 'log', '--all', '-1', '--format=%H', '--', name,
            ], { encoding: 'utf8' }).trim();
            return [
                name.slice('src/stats/'.length),
                childProcess.execFileSync('git', ['-C', indexerRoot, 'show', commit + ':' + name]),
            ];
        }));
    }
    return new Map(names.map(name => [
        name.slice('src/stats/'.length),
        childProcess.execFileSync('git', [
            '-C', indexerRoot, 'show', 'origin/develop:' + name,
        ]),
    ]));
}

function isBuiltIn(request) {
    return BUILT_INS.has(request.replace(/^node:/, ''));
}

function assertLocalRequires(file, source) {
    const absolute = path.join(SYNC_STATS, file);
    const literal = /\brequire\s*\(\s*(['"])([^'"]+)\1\s*\)/g;
    let literalCount = 0;
    let match;
    while((match = literal.exec(source)) !== null) {
        literalCount += 1;
        const request = match[2];
        if(isBuiltIn(request)) continue;
        assert.ok(request.startsWith('.'), file + ' requires non-built-in module ' + request);
        const resolved = path.resolve(path.dirname(absolute), request);
        const relative = path.relative(SYNC_STATS, resolved);
        assert.ok(relative !== '..' && !relative.startsWith('..' + path.sep) && !path.isAbsolute(relative),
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

describe('stats engine twin', function () {
    it('matches the xchain-indexer canonical file list and bytes', function () {
        const verdict = siblingCheckout(__dirname, indexerStatsPath());
        const syncFiles = listFiles(SYNC_STATS);
        const indexerFiles = readIndexerStats(verdict);
        const canonicalFiles = Array.from(indexerFiles.keys()).sort();
        const message = 'stats engine drifted; re-vendor src/stats byte-for-byte because the indexer copy is canonical';

        assert.deepStrictEqual(syncFiles, canonicalFiles, message);
        for(const file of syncFiles) {
            assert.ok(fs.readFileSync(path.join(SYNC_STATS, file)).equals(indexerFiles.get(file)),
                file + ': ' + message);
        }
    });

    it('is self-contained and uses only strict database reads', function () {
        for(const file of listFiles(SYNC_STATS)) {
            const source = fs.readFileSync(path.join(SYNC_STATS, file), 'utf8');
            assertLocalRequires(file, source);
            assert.ok(!/\.\s*doQuery\s*\(/.test(source),
                file + ' calls doQuery(); shared stats modules must use doQueryStrict()');
        }
    });
});
