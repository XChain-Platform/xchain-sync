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
 * XChain Sync - bounded catch-up grace for the checkpoint anchor (replica side)
 *
 * Incremental catch-up computes a state root only at each window tip, so a
 * genuine checkpoint inside a window has no local root to compare. That is
 * normal catch-up, but the source chooses the window bounds, so it can keep
 * every checkpoint below the tip rootless. The grace is therefore one-shot:
 * the first rootless cycle records the tip as a mark in sync_state, cycles
 * within CHECKPOINT_FRESHNESS_BLOCKS of that mark are catch-up, and later
 * rootless cycles count toward strict freshness. Only a verified anchor
 * clears the mark, so neither pacing nor a restart renews the grace.
 *
 * A Mixin: the methods below are installed on ClientSync.prototype by
 * client/sync.js, so `this` is the ClientSync instance.
 *
 ********************************************************************/

'use strict';

const { getLogger } = require('../observability');

module.exports = {

    catchUpAnchorMarkKey(){ return 'catch_up_anchor_mark:' + this.dbType; },

    // Read the stored mark once. A read fault throws, so the anchor cycle counts as
    // unanchored instead of granting a fresh grace.
    async loadCatchUpAnchorMark(){
        if(this._catchUpAnchorMark !== undefined) return;
        let value = null;
        if(this.db && typeof this.db.getSyncState === 'function')
            value = await this.db.getSyncState(this.catchUpAnchorMarkKey(), { rethrow: true });
        const mark = value === null || value === undefined ? null : Number(value);
        this._catchUpAnchorMark = Number.isSafeInteger(mark) && mark >= 0 ? mark : null;
    },

    // Judge a quorum-valid below-tip checkpoint that has no local root to compare.
    // Returns 'ahead' inside the grace and 'unanchored' once the tip has moved past it.
    async judgeRootlessCatchUp(cp){
        await this.loadCatchUpAnchorMark();
        const tip = this.lastAppliedBlock;
        const bound = Number(this.config['CHECKPOINT_FRESHNESS_BLOCKS']);
        if(this._catchUpAnchorMark === null){
            if(this.db && typeof this.db.setSyncState === 'function')
                await this.db.setSyncState(this.catchUpAnchorMarkKey(), String(tip), { rethrow: true });
            this._catchUpAnchorMark = tip;
            return 'ahead';
        }
        if(tip - this._catchUpAnchorMark <= bound) return 'ahead';
        getLogger().warn('Checkpoint-quorum anchor: checkpoint ' + cp.block_index + ' below tip ' + tip +
            ' for ' + this.chain + '/' + this.network + ' has no local root, and the catch-up grace from block ' +
            this._catchUpAnchorMark + ' is spent; counting this cycle as unanchored');
        return 'unanchored';
    },

    // Drop the mark once a checkpoint verifies, so a later catch-up starts a new grace.
    async clearCatchUpAnchorMark(){
        if(this._catchUpAnchorMark === null) return;
        this._catchUpAnchorMark = null;
        if(this.db && typeof this.db.deleteSyncState === 'function')
            await this.db.deleteSyncState(this.catchUpAnchorMarkKey());
    }
};
