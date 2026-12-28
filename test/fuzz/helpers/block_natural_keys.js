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
 **********************************************************************
 * Gives generated blocks and sync_meta rows the block_index the applier needs.
 */

'use strict';

// Give sync_meta rows a block_index too: the applier strips their node-local id and
// refuses a row left with no columns, so a bare { id } fixture row would throw.
const BLOCK_INDEX_KEYED_TABLES = ['blocks', 'sync_meta'];

// snapshotTablesObject (helpers/generators/payloads.js) fills every table,
// including blocks, with genericDataRow()'s random column names, which essentially
// never happen to name the column block_index. ClientApplier.insertRows requires
// that natural key for blocks (localSurrogateIdTables), so an unpatched generated
// snapshot throws on an apply path unrelated to what these properties exercise.
// Patching it in here keeps the fix with the applier suites rather than reshaping
// the shared generator for every other suite that uses it.
function withBlockNaturalKeys(snapshot) {
    if (!snapshot || !snapshot.tables) return snapshot;
    let tables = { ...snapshot.tables };
    for (let name of BLOCK_INDEX_KEYED_TABLES) {
        if (!tables[name]) continue;
        tables[name] = tables[name].map((row, index) => ({
            ...row,
            block_index: row.block_index == null ? index : row.block_index,
        }));
    }
    return { ...snapshot, tables };
}

module.exports = { withBlockNaturalKeys };
