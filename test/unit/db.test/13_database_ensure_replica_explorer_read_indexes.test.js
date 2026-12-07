// Copyright © 2025–2026 Dankest, LLC
// SPDX-License-Identifier: AGPL-3.0-or-later

'use strict';

const { assert, sinon, makeDb, silenceConsole } = require('./support/helpers');

const explorerIndexes = new Map([
    ['blocks', new Set(['block_time'])],
    ['contracts', new Set(['block_index'])],
    ['contract_executions', new Set(['gas_used', 'method_name'])]
]);

function stubSchema(db, indexesPresent){
    const calls = [];
    sinon.stub(db, 'doQuery').callsFake(async (sql, params) => {
        calls.push({ sql, params });
        if(/information_schema\.tables/.test(sql))
            return explorerIndexes.has(params[1]) ? [{ table_name: params[1] }] : [];
        if(/information_schema\.statistics/.test(sql)){
            const names = explorerIndexes.get(params[1]);
            return indexesPresent && names && names.has(params[2]) ? [{ index_name: params[2] }] : [];
        }
        return [];
    });
    return calls;
}

describe('Database replica Explorer read indexes', function(){
    let db;
    beforeEach(function(){ silenceConsole(); db = makeDb('indexer'); });
    afterEach(async function(){ sinon.restore(); await db.close(); });

    it('adds exactly the four missing Explorer read indexes', async function(){
        const calls = stubSchema(db, false);
        await db.ensureReplicaBlockIndexes();
        const alters = calls.map(call => call.sql).filter(sql => /^ALTER TABLE/.test(sql));
        assert.deepStrictEqual(alters, [
            'ALTER TABLE `blocks` ADD INDEX `block_time` (block_time, block_index)',
            'ALTER TABLE `contracts` ADD INDEX `block_index` (block_index)',
            'ALTER TABLE `contract_executions` ADD INDEX `gas_used` (gas_used, action_index)',
            'ALTER TABLE `contract_executions` ADD INDEX `method_name` (method_name(191), action_index)'
        ]);
    });

    it('does not alter a replica that already has all four indexes', async function(){
        const calls = stubSchema(db, true);
        await db.ensureReplicaBlockIndexes();
        assert.strictEqual(calls.filter(call => /^ALTER TABLE/.test(call.sql)).length, 0);
    });
});
