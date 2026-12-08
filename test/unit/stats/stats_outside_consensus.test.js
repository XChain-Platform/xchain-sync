'use strict';

// Copyright (c) 2025-2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

const assert = require('assert');
const fs = require('fs');
const path = require('path');
const lifecycle = require('../../../src/table_lifecycle');
const replicatedTables = require('../../../src/schema/replicated_tables');
const tableSets = require('../../../src/server/snapshot_builder/table_sets');

const ROOT = path.resolve(__dirname, '../../..');
const STATS_TABLES = Object.freeze([
    'stats_address',
    'stats_counts',
    'stats_dispenser',
    'stats_market',
    'stats_members',
    'stats_token'
]);

function flattened(value){
    if(value instanceof Set) return Array.from(value);
    if(Array.isArray(value)) return value;
    if(value === null || typeof value !== 'object') return value === undefined ? [] : [value];
    return Object.values(value || {}).flatMap(flattened);
}

function sourceFiles(directory){
    const files = [];
    for(const entry of fs.readdirSync(directory, { withFileTypes: true })){
        const absolute = path.join(directory, entry.name);
        if(entry.isDirectory()) files.push(...sourceFiles(absolute));
        else if(entry.isFile()) files.push(absolute);
    }
    return files;
}

function stripComments(source){
    return source
        .replace(/\/\*[\s\S]*?\*\//g, '')
        .replace(/(^|[^:])\/\/.*$/gm, '$1')
        .replace(/--.*$/gm, '');
}

describe('stats tables stay outside replica consensus and transport', function(){
    it('classifies all six tables as unhashed follower-derived state', function(){
        const rows = lifecycle.TABLES.filter(row => STATS_TABLES.includes(row.table));
        assert.deepStrictEqual(rows.map(row => row.table).sort(), STATS_TABLES.slice().sort());
        for(const row of rows){
            assert.strictEqual(row.replication, 'follower-derived', row.table);
            assert.deepStrictEqual(row.hashed.classes, [], row.table);
        }
    });

    it('excludes every stats table from replica streams, healing, and snapshots', function(){
        const excludedSets = [
            replicatedTables.getReplicatedTables('indexer'),
            replicatedTables.getSchemaHealingTables('indexer'),
            flattened(lifecycle.streamTopology()),
            tableSets.indexerBlockScopedSet(),
            tableSets.indexerFullDumpSet(),
            tableSets.INDEXER_INBAND_PAGED,
            tableSets.INDEXER_INCREMENTAL_SKIP,
            flattened(tableSets.decoderIncrementalSets())
        ];
        for(const name of STATS_TABLES){
            assert.strictEqual(tableSets.OPERATOR_LOCAL_TABLES.has(name), true,
                name + ' must be operator-local');
            for(const set of excludedSets){
                assert.strictEqual(new Set(flattened(set)).has(name), false,
                    name + ' leaked into a replica transport set');
            }
        }
    });
});

describe('stats table names stay outside consensus code', function(){
    it('keeps concrete stats table names confined to their model, DDL, and lifecycle declarations', function(){
        const src = path.join(ROOT, 'src');
        const allowed = [
            'src/db/stats/',
            'src/stats/',
            'src/table_lifecycle/'
        ];
        for(const file of sourceFiles(src)){
            const relative = path.relative(ROOT, file).split(path.sep).join('/');
            const source = stripComments(fs.readFileSync(file, 'utf8'));
            for(const name of STATS_TABLES){
                if(!new RegExp('\\b' + name + '\\b').test(source)) continue;
                const permitted = allowed.some(prefix => relative.startsWith(prefix)) ||
                    relative === 'src/sql/' + name + '.sql';
                assert.strictEqual(permitted, true,
                    name + ' appears outside stats model boundaries in ' + relative);
            }
        }
    });

    it('names no stats table in consensus, hash, merkle, checkpoint, or server code', function(){
        const targets = [
            'src/client/block_hasher.js',
            'src/client/hash_verifier.js',
            'src/client/state_hash_classes.js',
            'src/consensus',
            'src/state_commitment',
            'src/checkpoint.js',
            'src/server'
        ];
        for(const target of targets){
            const absolute = path.join(ROOT, target);
            const files = fs.statSync(absolute).isDirectory() ? sourceFiles(absolute) : [absolute];
            for(const file of files){
                const source = stripComments(fs.readFileSync(file, 'utf8'));
                for(const name of STATS_TABLES)
                    assert.doesNotMatch(source, new RegExp('\\b' + name + '\\b'), target + ': ' + name);
            }
        }

        const merkleFiles = fs.readdirSync(path.join(ROOT, 'src'))
            .filter(name => name.startsWith('merkle'))
            .flatMap(name => {
                const absolute = path.join(ROOT, 'src', name);
                return fs.statSync(absolute).isDirectory() ? sourceFiles(absolute) : [absolute];
            });
        for(const file of merkleFiles){
            const source = stripComments(fs.readFileSync(file, 'utf8'));
            for(const name of STATS_TABLES)
                assert.doesNotMatch(source, new RegExp('\\b' + name + '\\b'), file + ': ' + name);
        }
    });
});
