/********************************************************************
 *
 * Copyright © 2025-2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC - https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md. A commercial
 * license (without AGPL source-disclosure terms) is available -
 * contact legal@dankest.llc.
 *
 ********************************************************************/

'use strict';

// Columns the DATABASE computes, which a replication INSERT must never name.
// The source ships block-scoped rows and full snapshots with SELECT *, so a generated
// column rides the wire like any other and ClientApplier builds its INSERT column list
// from the row's own keys. Naming a generated column is MariaDB errno 1906: a warning
// on a permissive server and a hard error under STRICT_TRANS_TABLES (the modern
// default). A follower then rolls back and cannot apply that payload.
//
// The failure is wider than the one gate it belongs to. state_key_bin comes with the
// state_key_collation flag-day, and contract_state rides the per-block stream on its
// own, so the error surfaces the first time a follower applies a block that carries
// contract state, and a suite that never replicates contract state passes straight
// over it without ever naming the column.
//
// Frozen map rather than an information_schema lookup, deliberately: the applier's
// insert path is on the hot loop and its query sequence is pinned by unit tests, so a
// per-table schema probe would cost a round trip and change what those tests observe.
// Correctness is held by the drift guard in test/unit/generated_columns.test.js, which
// derives this map from the indexer's own DDL and fails if a table gains or loses a
// generated column.
const GENERATED_COLUMNS = Object.freeze({
    // Numeric shadow of amount, GENERATED ALWAYS AS (CAST(amount AS DECIMAL(65,18))) VIRTUAL.
    balances: Object.freeze(['amount_num']),
    // Binary-collation shadow of state_key, GENERATED ALWAYS AS (state_key) VIRTUAL.
    contract_state: Object.freeze(['state_key_bin']),
    // Indexed projection of the historical LOWER(tick) name lookup.
    index_tickers: Object.freeze(['tick_lower'])
});

// The generated columns of `table` as a Set, empty for every table that has none.
// Cached per table so the applier's per-batch call is a map lookup.
const _sets = new Map();
function generatedColumns(table){
    if(!_sets.has(table))
        _sets.set(table, new Set(Object.prototype.hasOwnProperty.call(GENERATED_COLUMNS, table) ? GENERATED_COLUMNS[table] : []));
    return _sets.get(table);
}

module.exports = { GENERATED_COLUMNS, generatedColumns };
