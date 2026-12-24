/*********************************************************************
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
 **********************************************************************
 *
 * Make an indexer snapshot's transparency rows match its pinned blocks.
 *
 ********************************************************************/

'use strict';

const envConfig = require('../../config');

function syncMetaKey(row){
    return String(row.block_index);
}

// The highest height whose recorded row may ship as it is.
//
// The indexer rewinds blocks on a reorg, but the poller prunes sync_meta only when it
// next polls, so until then the log's newest rows can describe orphaned blocks, some
// of them above the source tip. A follower that applied one would keep it: a reorg
// event above its tip is ignored and sync_meta is INSERT IGNOREd on block_index.
// The search stops at the poller's reorg reach, below which no reorg is resolved.
async function recordedThrough(db, logTip, lastBlock, conn){
    const top = Math.min(logTip, lastBlock);
    const floor = Math.max(-1, top - envConfig.reorgWalkBackDepth(db.chain, db.network));
    const match = await db.findNewestMatchingSyncMeta(floor, top, conn);
    if(match && match.length) return Number(match[0].tip);
    // Nothing in reach matches; never synthesize rows below the log's first height.
    const bounds = await db.getSyncMetaBounds(conn);
    return Math.max(floor, Number(bounds[0].lo) - 1);
}

// Split a snapshot's sync_meta into recorded rows to keep and rows built from blocks.
// Returns { keepRow, extras }: keepRow admits a recorded row, extras covers the heights
// above the last admitted one through lastBlock.
async function planSyncMetaRows(db, fromBlock, lastBlock, conn){
    const plan = { keepRow: () => true, extras: [] };
    if(((db && db.dbType) || 'indexer') !== 'indexer') return plan;
    const rows = await db.getSyncMetaTip(conn);
    const tip = rows && rows.length ? rows[0].tip : null;
    if(tip === null || tip === undefined) return plan;
    const through = await recordedThrough(db, Number(tip), Number(lastBlock), conn);
    plan.keepRow = row => Number(row.block_index) <= through;
    const start = Math.max(through + 1, Number(fromBlock));
    if(start <= lastBlock) plan.extras = await db.getBlockHashRowsInRange(start, lastBlock, conn);
    return plan;
}

module.exports = { planSyncMetaRows, syncMetaKey };
