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
 *
 * XChain Sync - Source payload table policy
 *
 ********************************************************************/

const validation = require('../util/validation');
const replicatedTables = require('../schema/replicated_tables');
const {
    OPERATOR_LOCAL_TABLES, SOURCE_UNSTREAMED_TABLES, REPLICA_LEDGER_TABLES,
    decoderIncrementalSets, indexerBlockScopedSet, indexerFullDumpSet
} = require('../server/snapshot_builder/table_sets');
const { UPDATED_ROWS_TABLES } = require('../server/updated_rows/table_specs.js');

const FORBIDDEN = new Set([
    ...OPERATOR_LOCAL_TABLES, ...SOURCE_UNSTREAMED_TABLES, ...REPLICA_LEDGER_TABLES
]);

// List the snapshot-class indexer tables a live block may carry beside its data map.
const SNAPSHOT_ROW_TABLES = Object.freeze(['pubkeys']);

// List the tables whose rows an older file gains through a later link.
const LINKED_FILE_TABLES = Object.freeze(['mappings_files']);

function allowedTables(channel, dbType){
    if(channel === 'updated_rows')
        return dbType === 'decoder' ? new Set() : new Set(UPDATED_ROWS_TABLES);
    if(channel === 'snapshot_rows')
        return dbType === 'decoder' ? new Set() : new Set(SNAPSHOT_ROW_TABLES);
    if(channel === 'linked_files')
        return dbType === 'decoder' ? new Set() : new Set(LINKED_FILE_TABLES);
    const allowed = new Set(replicatedTables.getReplicatedTables(dbType));
    if(channel === 'incremental' && dbType === 'decoder'){
        for(const table of decoderIncrementalSets().fullDump) allowed.add(table);
    }
    if(channel === 'incremental' && dbType !== 'decoder'){
        for(const table of indexerBlockScopedSet()) allowed.add(table);
        for(const table of indexerFullDumpSet()) allowed.add(table);
    }
    return allowed;
}

function assertSourceTables(channel, tableMap, dbType){
    if(!tableMap || typeof tableMap !== 'object' || Array.isArray(tableMap)) return;
    const allowed = allowedTables(channel, dbType);
    for(const table of Object.keys(tableMap)){
        const check = validation.validateIdentifier(table);
        if(!check.valid) throw new Error('Rejected table name in ' + channel + ': ' + table + ' (' + check.reason + ')');
        if(REPLICA_LEDGER_TABLES.has(table) && channel === 'incremental') continue;
        if(FORBIDDEN.has(table)) throw new Error('Rejected source-owned write to local table ' + table + ' on ' + channel);
        if(!allowed.has(table)) throw new Error('Rejected unregistered source table ' + table + ' on ' + channel);
    }
}

module.exports = { FORBIDDEN, SNAPSHOT_ROW_TABLES, allowedTables, assertSourceTables };
