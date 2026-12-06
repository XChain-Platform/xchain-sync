/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 ********************************************************************/

// Class guard for source-named tables in the replica applier. Every ClientApplier
// method is enumerated from the prototype and driven with a source payload whose table
// maps name hostile tables, so a new apply channel that skips the table policy fails
// here without this file naming it.

const assert = require('node:assert');
const ClientApplier = require('../../../src/client/applier');
const ClientSync = require('../../../src/client/sync');
const { SCHEMA_VERSION } = require('../../../src/schema/version');

const HOSTILE = ['zz_wire_probe', 'sync_state', 'sync_halt', 'zz_probe;DROP', '__proto__'];
const LEGIT = 'blocks';

function hostileMap(names){
    const rows = [{ id: 1, block_index: 1, action_index: 1 }];
    return JSON.parse(JSON.stringify(Object.fromEntries(names.map(name => [name, rows]))));
}

function sourcePayload(map){
    return { schema_version: SCHEMA_VERSION.indexer, block_index: 1, block_height: 1, since_block: 0,
        data: map, tables: map, updated_rows: map, full: true };
}

function recordingDb(calls){
    const nulls = new Set(['getSyncState', 'getBlockHashRow', 'getLastBlock']);
    return new Proxy({ dbType: 'indexer' }, {
        get(target, key){
            if(key in target) return target[key];
            if(key === 'then') return undefined;
            return async (...args) => {
                calls.push({ method: String(key), strings: args.filter(arg => typeof arg === 'string') });
                if(key === 'findStreamableTableNames') return [LEGIT];
                if(key === 'commitTransaction') return true;
                return nulls.has(key) ? null : [];
            };
        }
    });
}

async function drive(name, names){
    const calls = [];
    const applier = new ClientApplier(recordingDb(calls), { startTimer: () => 0, getTimer: () => 0 }, 'BTC', 'regtest');
    const map = hostileMap(names);
    const shapes = [[sourcePayload(map), {}], [map, {}]];
    for(const args of shapes){
        try {
            await Promise.race([Promise.resolve().then(() => applier[name](...args)),
                new Promise(resolve => setTimeout(resolve, 100))]);
        } catch(err){ /* a refusal by throw is the safe outcome */ }
    }
    return calls;
}

function naming(calls, names){
    return calls.filter(call => call.strings.some(text =>
        names.some(name => text === name || new RegExp('\\b' + name.replace(/\W/g, '\\$&') + '\\b').test(text))));
}

function methodNames(){
    return Object.getOwnPropertyNames(ClientApplier.prototype)
        .filter(name => name !== 'constructor' && typeof ClientApplier.prototype[name] === 'function');
}

async function driveStoredSequence(names){
    const calls = [];
    const applier = new ClientApplier(recordingDb(calls),
        { startTimer: () => 0, getTimer: () => 0 }, 'BTC', 'regtest');
    const payload = sourcePayload(hostileMap(names));
    for(let pass = 0; pass < 2; pass++){
        for(const name of methodNames()){
            try {
                await Promise.race([Promise.resolve().then(() => applier[name](payload, {})),
                    new Promise(resolve => setTimeout(resolve, 100))]);
            } catch(err){ /* a refusal by throw is the safe outcome */ }
        }
    }
    return calls;
}

function bootstrapWireMethods(){
    return Object.getOwnPropertyNames(ClientSync.prototype).filter(name => {
        const member = ClientSync.prototype[name];
        return name !== 'constructor' && typeof member === 'function' &&
            member.toString().includes('this.fetchBootstrapWindow(');
    });
}

async function driveBootstrapMethod(name, hostile){
    const calls = [];
    const payload = sourcePayload(hostileMap([hostile]));
    const sync = Object.assign(Object.create(ClientSync.prototype), {
        db: recordingDb(calls), dbType: 'indexer', chain: 'BTC', network: 'regtest',
        config: {}, _stopping: false, _halted: false,
        primarySource: () => 'http://127.0.0.1:9',
        discoverBootstrapRange: async () => ({ tip: 2, base: 1 }),
        fetchAndApplySchema: async () => {}, syncLookupTablesPaged: async () => {},
        fetchBootstrapWindow: async () => payload,
        applyBootstrapWindow: async () => true, finishBootstrapFromHeight: async () => true,
    });
    await ClientSync.prototype[name].call(sync, 1);
    return calls;
}

describe('replica applier source-table class guard @security', function(){
    this.timeout(60000);

    it('reaches the database with a registered table, so the drive is live', async function(){
        const calls = await drive('applyBlock', [LEGIT]);
        assert.ok(naming(calls, [LEGIT]).some(call => call.method === 'insertRowValues'),
            'positive control never wrote ' + LEGIT + ': ' + JSON.stringify(calls));
    });

    it('never passes a hostile source table to the database from any applier method', async function(){
        const names = methodNames();
        assert.ok(names.length > 30, 'prototype enumeration found only ' + names.length + ' methods');
        const failures = [];
        for(const name of names){
            for(const hostile of HOSTILE){
                const hits = naming(await drive(name, [hostile]), [hostile]);
                const pair = name + ' ' + hostile;
                if(hits.length) failures.push(pair + ' -> ' + hits[0].method + ' ' + hits[0].strings.join(' | '));
            }
        }
        assert.deepStrictEqual(failures, []);
    });

    it('never carries a hostile table through this storage between applier methods', async function(){
        const failures = [];
        for(const hostile of HOSTILE){
            const hits = naming(await driveStoredSequence([hostile]), [hostile]);
            if(hits.length) failures.push(hostile + ' -> ' + hits[0].method + ' ' + hits[0].strings.join(' | '));
        }
        assert.deepStrictEqual(failures, []);
    });

    it('never passes bootstrap JSON table names to a database sink outside the applier', async function(){
        const methods = bootstrapWireMethods();
        assert.ok(methods.length > 0, 'no ClientSync member consumes fetchBootstrapWindow');
        const failures = [];
        for(const name of methods){
            for(const hostile of HOSTILE){
                const hits = naming(await driveBootstrapMethod(name, hostile), [hostile]);
                if(hits.length) failures.push(name + ' ' + hostile + ' -> ' + hits[0].method);
            }
        }
        assert.deepStrictEqual(failures, []);
    });
});
