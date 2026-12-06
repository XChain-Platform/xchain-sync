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

const assert = require('node:assert');
const sinon = require('sinon');
const ClientApplier = require('../../../src/client/applier');
const { allowedTables, FORBIDDEN } = require('../../../src/client/apply_table_policy');

function makeApplier(){
    return new ClientApplier({ dbType: 'indexer' }, {});
}

describe('source payload table policy @regression', function(){
    afterEach(function(){ sinon.restore(); });

    it('keeps every channel allowlist disjoint from replica-local tables', function(){
        for(const channel of ['live', 'incremental', 'updated_rows']){
            for(const table of allowedTables(channel, 'indexer'))
                assert.strictEqual(FORBIDDEN.has(table), false, channel + ':' + table);
        }
    });

    it('rejects local and unknown tables before the first live write', async function(){
        for(const table of ['sync_state', 'sync_halt', 'state_tree_roots', 'unknown_remote_table']){
            const applier = makeApplier();
            const insert = sinon.stub(applier, 'insertRows').resolves();
            await assert.rejects(() => applier.insertBlockRows({ blocks: [{ id: 1 }], [table]: [{ id: 2 }] }),
                /Rejected/);
            assert.strictEqual(insert.called, false);
        }
    });

    it('rejects local tables on incremental and updated rows channels', async function(){
        const incremental = makeApplier();
        sinon.stub(incremental, 'insertRows').resolves();
        await assert.rejects(() => incremental.insertSnapshotTables({ sync_state: [{ id: 1 }] }), /Rejected/);
        assert.strictEqual(incremental.insertRows.called, false);

        const updated = makeApplier();
        sinon.stub(updated, 'upsertRows').resolves();
        await assert.rejects(() => updated.applyUpdatedRows({ sync_halt: [{ id: 1 }] }), /Rejected/);
        assert.strictEqual(updated.upsertRows.called, false);
    });

    it('continues to accept registered live and updated tables', async function(){
        const applier = makeApplier();
        sinon.stub(applier, 'insertRows').resolves();
        sinon.stub(applier, 'upsertRows').resolves();
        await applier.insertBlockRows({ blocks: [{ block_index: 1 }] });
        await applier.applyUpdatedRows({ tokens: [{ action_index: 1 }] });
        assert.strictEqual(applier.insertRows.calledOnce, true);
        assert.strictEqual(applier.upsertRows.calledOnce, true);
    });
});
