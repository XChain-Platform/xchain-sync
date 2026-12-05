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
 * XChain Sync - incremental catch-up source failover (replica side)
 *
 * One catch-up pass downloads from one source. When that source refuses the
 * pass (an HTTP error status, a transport failure, or a body that does not
 * parse) while another active source reports a tip above the committed tip,
 * the pass runs again on that peer, highest reported tip first, each source
 * at most once per pass. Nothing lasting changes: the preferred source,
 * quorum, strikes and eviction stay as they were, and the next pass starts
 * from the preferred source again.
 *
 * A Mixin: the methods below are installed on ClientSync.prototype by
 * client/sync.js, so `this` is the ClientSync instance.
 *
 ********************************************************************/

'use strict';

const util = require('node:util');
const { getLogger } = require('../observability');

const SNAPSHOT_BODY_CORRUPT = 'ERR_SNAPSHOT_BODY_CORRUPT';

function isContentLengthOverflow(error){
    if(!error) return false;
    return error.code === 'ERR_FR_MAX_CONTENT_LENGTH_EXCEEDED' ||
           !!(error.message && error.message.includes('maxContentLength'));
}

// Local database, apply and schema faults carry none of these shapes, so they
// keep their own handling and never move the pass to another source.
function isSourceRefusal(error){
    if(!error) return false;
    if(error.response && Number.isInteger(error.response.status)) return true;
    return error.isAxiosError === true || error.code === SNAPSHOT_BODY_CORRUPT ||
        isContentLengthOverflow(error);
}

function refusalText(error){
    if(error.response && Number.isInteger(error.response.status)) return 'HTTP ' + error.response.status;
    if(isContentLengthOverflow(error)) return 'response exceeded SNAPSHOT_MAX_CONTENT';
    return error.code || error.message || util.format(error);
}

module.exports = {

    isContentLengthOverflow,

    // Builds the error for a snapshot or lookup body that does not parse, tagged so
    // a catch-up pass treats it as the source's fault.
    corruptSnapshotBodyError(message){
        const error = new Error(message);
        error.code = SNAPSHOT_BODY_CORRUPT;
        return error;
    },

    // Picks the untried active peer with the highest reported tip above the committed
    // tip, ties in configured order. Null when the error is not a source refusal, the
    // replica has no committed tip, or no untried peer claims to be ahead.
    catchUpFailoverPeer(source, error, dbTip, attempted){
        if(!isSourceRefusal(error) || !Number.isInteger(dbTip)) return null;
        let best = null;
        for(const i of this.activeSourceIndices()){
            const peer = this.sources[i];
            const tip = this._sourceLastReportedTip.get(i);
            if(peer === source || (attempted && attempted.has(peer))) continue;
            if(!Number.isFinite(tip) || tip <= dbTip) continue;
            if(best === null || tip > best.tip) best = { source: peer, tip };
        }
        return best;
    },

    // Re-runs a refused pass on a peer that reports more blocks. Returns true when
    // this call owned the failure (a peer pass ran, or the strict or halt gate refused
    // it), false when no peer qualifies and the caller keeps its own handling.
    async failOverCatchUp(source, sinceBlock, error, dbTip, refreshCurrentTip, attempted){
        if(this._stopping) return false;
        const peer = this.catchUpFailoverPeer(source, error, dbTip, attempted);
        if(peer === null) return false;
        if(this.incrementalCatchUpBlocked(sinceBlock)) return true;
        const tried = new Set(attempted || []);
        tried.add(source);
        getLogger().warn('Incremental catch-up from block ' + sinceBlock + ' was refused by ' + source +
            ' (' + refusalText(error) + ') while ' + peer.source + ' reports tip ' + peer.tip +
            ' above the committed tip ' + dbTip + '; running the pass on ' + peer.source);
        await this.runIncrementalCatchUp(refreshCurrentTip, peer.source, tried);
        return true;
    }
};
