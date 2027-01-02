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
 **********************************************************************/

const WebSocket = require('ws');
const { encodeTables, bigIntReplacer } = require('../../util/wire_codec');
const util = require('node:util');
const { getLogger } = require('../../observability');
const logger = getLogger();

// Assign an own, enumerable property even for caller-supplied names such as
// '__proto__', where plain assignment would re-parent the object instead.
function setOwn(obj, key, value){
    Object.defineProperty(obj, key, { value, writable: true, enumerable: true, configurable: true });
}

function buildInfraMessage(event, infraTables, subs){
    let infraMessage = null;

    // Pre-build the infra-only filtered message if any subscriber needs it.
    // infra-only is indexer-only (decoder has no infra tables concept), but we
    // still check the subscriber's mode here for symmetry.
    let hasInfraOnly = false;
    for(let ws of subs){
        if(ws._syncMode === 'infra-only'){ hasInfraOnly = true; break; }
    }
    if(hasInfraOnly && event && event.data && infraTables){
        // Filter block rows from `data`, then re-emit that key; filtering
        // `event.tables` leaves infra-only subscribers receiving the full block.
        // Keeping the key identical preserves consumer decoding of filtered payloads.
        let filteredTables = {};
        for(let tbl of Object.keys(event.data)){
            if(infraTables.has(tbl)){
                filteredTables[tbl] = event.data[tbl];
            }
        }
        let infraEvent = Object.assign({}, event, { data: encodeTables(filteredTables), sync_mode: 'infra-only' });
        // Filter updated_rows to the infra subset too (e.g. stakes/delegations are
        // infra tables), so infra-only subscribers still receive in-place mutations
        // to the consensus-relevant tables they do track.
        if(event.updated_rows){
            let filteredUpdated = {};
            for(let tbl of Object.keys(event.updated_rows)){
                if(infraTables.has(tbl))
                    filteredUpdated[tbl] = event.updated_rows[tbl];
            }
            infraEvent.updated_rows = encodeTables(filteredUpdated);
        }
        // Drop snapshot-class and linked-file rows, which no infra table includes.
        delete infraEvent.snapshot_rows;
        delete infraEvent.linked_files;
        infraMessage = JSON.stringify(infraEvent, bigIntReplacer);
    }
    return infraMessage;
}

module.exports = {

    updateStatus(chain, network, statusObj){
        // dbType is part of the statusObj per ServerPoller.updateStatus.
        // Fall back to 'indexer' for backward compat with code that doesn't set it.
        let dbType = (statusObj && statusObj.dbType) || 'indexer';
        this.statusData.set(this.key(chain, network, dbType), statusObj);
    },

    // Expire successfully-read cached status after SYNC_STATUS_MAX_AGE_MS: fail closed
    // on replica freshness while retaining diagnostic heights and hashes.
    // Return undated status unchanged because its age is unknowable.

    // Only successful database reads refresh this overwrite-only cache. A failed or
    // hung poll leaves the last healthy value while periodic status sends continue,
    // preventing a consumer silence timeout from detecting measurement loss.

    // Once stale, replica_seconds_behind is unknowable and must be null. status_stale
    // and measured_age_ms distinguish measurement failure from actual height zero;
    // retained chain positions remain diagnostics for operators.

    // Every status view uses this accessor, so expiry applies equally to broadcasts,
    // initial subscriber snapshots, validator lag, and REST responses.
    getStatus(chain, network, dbType){
        let status = this.statusData.get(this.key(chain, network, dbType));
        if(!status || typeof status.measured_at !== 'number') return status || null;
        let maxAge = Number(this.config && this.config['SYNC_STATUS_MAX_AGE_MS']);
        if(!Number.isFinite(maxAge) || maxAge <= 0) maxAge = 180000;
        let age = Date.now() - status.measured_at;
        if(age <= maxAge) return status;
        return Object.assign({}, status, {
            replica_stale:          true,
            replica_seconds_behind: null,
            status_stale:           true,
            measured_age_ms:        age
        });
    },

    // Broadcast by chain/network/event.dbType, defaulting dbType to indexer.
    // Infra-only block subscribers receive only `infraTables` rows from `data`.
    // Subscriber keys isolate db types so decoder and indexer streams cannot cross.
    broadcast(chain, network, event, infraTables){
        let dbType = (event && event.dbType) || 'indexer';
        let key  = this.key(chain, network, dbType);
        let subs = this.subscribers.get(key);
        if(!subs || subs.size === 0) return;

        // Encode Buffer columns from `data` before JSON serialization to prevent
        // replica blob corruption (see src/util/wire_codec.js).
        // The wire sentinel preserves binary types that JSON.stringify would reshape.
        let wireEvent = event;
        if(event && (event.data || event.updated_rows || event.snapshot_rows || event.linked_files)){
            wireEvent = Object.assign({}, event);
            if(event.data)         wireEvent.data         = encodeTables(event.data);
            // updated_rows carries the same { table: [rows] } shape as data and may
            // hold binary columns (e.g. attests/xcalls payload blobs), so it must ride
            // the same base64 wire encoding or those columns corrupt on the replica.
            if(event.updated_rows) wireEvent.updated_rows = encodeTables(event.updated_rows);
            if(event.snapshot_rows) wireEvent.snapshot_rows = encodeTables(event.snapshot_rows);
            if(event.linked_files) wireEvent.linked_files = encodeTables(event.linked_files);
        }
        let fullMessage = JSON.stringify(wireEvent, bigIntReplacer);
        let infraMessage = buildInfraMessage(event, infraTables, subs);

        // Advance subscriber lag cursors only for block events; reorg and status
        // events do not represent applied progression.
        // Status compares this cursor with the heartbeat-applied height.
        let sentBlock = (event && event.type === 'block' && typeof event.block_index === 'number')
            ? event.block_index : null;

        // send may evict a backpressured socket before cursor assignment. Updating the
        // detached object remains harmless and avoids coupling delivery accounting to
        // subscription mutation.
        for(let ws of subs){
            if(ws._syncMode === 'infra-only' && infraMessage){
                this.send(ws, infraMessage, true);
            } else {
                this.send(ws, fullMessage, true);
            }
            if(sentBlock !== null)
                ws._syncLastSentBlock = sentBlock;
        }
    },

    // Lag remains unknown until both sent and heartbeat heights exist; zero means caught up.
    // A heartbeat height above the served tip after a reorg is also unknown.
    // Clamp ordinary negative lag to zero, but never clamp a height above the served tip.
    getSubscribers(chain, network, dbType){
        let subs = this.subscribers.get(this.key(chain, network, dbType));
        if(!subs) return [];
        let out = [];
        for(let ws of subs){
            let lastSent = (typeof ws._syncLastSentBlock === 'number') ? ws._syncLastSentBlock : null;
            let applied  = (typeof ws._syncAppliedBlock === 'number')  ? ws._syncAppliedBlock  : null;
            let tip      = this.servedTip(chain, network, dbType, lastSent);
            let aboveTip = applied !== null && tip !== null && applied > tip;
            let lag = (lastSent !== null && applied !== null && !aboveTip) ? Math.max(0, lastSent - applied) : null;
            let heartbeatReceived = ws._syncAppliedBlock !== null && !aboveTip;
            // heartbeatReceived means the applied baseline is valid, not merely present.
            // Reorg-invalidated heights and clients that never report both stay unknown,
            // preventing alerts from silently reading them as synchronized.
            out.push({
                ip: ws._syncIp || null,
                lastSentBlock: lastSent,
                appliedBlock: applied,
                lag,
                heartbeatReceived,
                // Keep unknown lag explicit so consumers never treat null as caught up;
                // known lag includes a genuine zero.
                // Clients without heartbeats remain explicitly unknown.
                lagStatus: heartbeatReceived ? 'known' : 'unknown'
            });
        }
        return out;
    },

    broadcastStatus(chain, network, dbType){
        let type = dbType || 'indexer';
        let key = this.key(chain, network, type);
        let status = this.getStatus(chain, network, type);
        if(!status) return;

        let subs = this.subscribers.get(key);
        if(!subs || subs.size === 0) return;

        let event = { type: 'status', chain, network, dbType: type, ...status };
        let message = JSON.stringify(event, bigIntReplacer);
        for(let ws of subs){
            this.send(ws, message, true);
        }
    },

    send(ws, message, isPreSerialized){
        if(ws.readyState !== WebSocket.OPEN) return;

        let data = isPreSerialized ? message : JSON.stringify(message, bigIntReplacer);

        // Drop peers at the hard buffer ceiling or after a non-draining stall.
        // Reset the stall window on any downward progress so slow replicas stay connected.
        // The byte ceiling bounds server memory before a stalled timer has elapsed.

        // A flat or growing buffer continues one stall window; any reduction resets it.
        // This keeps slow but draining replicas connected and prevents repeated bootstrap
        // churn under sustained traffic.
        let buffered = ws.bufferedAmount;
        let drop     = null;
        if(buffered > this.config['WS_BACKPRESSURE_MAX_BYTES']){
            drop = 'buffer ceiling exceeded (' + buffered + ' bytes)';
        } else if(buffered > 0 && buffered >= (ws._syncLastBuffered || 0)){
            // Flat or growing since the last send: start or continue the stall window.
            if(!ws._syncBackpressureSince) ws._syncBackpressureSince = Date.now();
            else if(Date.now() - ws._syncBackpressureSince > this.config['WS_BACKPRESSURE_STALL_MS'])
                drop = 'send buffer not draining for ' + this.config['WS_BACKPRESSURE_STALL_MS'] + 'ms';
        } else {
            // Drained to zero or made downward progress since the last send: healthy.
            ws._syncBackpressureSince = null;
        }
        ws._syncLastBuffered = buffered;

        if(drop){
            logger.info('WebSocket backpressure: dropping ' + ws._syncIp + ' (' + drop + ')');
            ws.close(1008, 'Backpressure: ' + drop);
            this.removeSubscription(ws);
            return;
        }

        try {
            ws.send(data);
        } catch(e){
            logger.info(util.format('WebSocket send error:', e));
            this.removeSubscription(ws);
        }
    },

    // Record a named-validator REST heartbeat (POST /validator-heartbeat in api.js).
    // Returns false and keeps any prior entry when the height fails acceptsAppliedHeight.
    recordValidatorHeartbeat(chain, network, dbType, validatorId, appliedHeight, appliedBlockTime){
        if(!this.acceptsAppliedHeight(chain, network, dbType, appliedHeight, null)) return false;
        let key = this.key(chain, network, dbType);
        if(!this.validatorHeartbeats.has(key))
            this.validatorHeartbeats.set(key, new Map());
        this.validatorHeartbeats.get(key).set(validatorId, {
            applied_height:     appliedHeight,
            applied_block_time: appliedBlockTime != null ? appliedBlockTime : null,
            last_seen:          Date.now()
        });
        return true;
    },

    // Exclude stale validators from `total` but retain their last applied height.
    // Surface expected validators that never reported as absent; null lag means unknown.
    // expected_total is null when no roster establishes a denominator.

    // `total` counts live recorded validators; `unknown_count` counts records whose lag
    // cannot be computed. Status is known, unknown, stale, or absent so operators can
    // distinguish distance, liveness, and membership gaps.

    // Stale entries stay visible but cannot prop up total. Roster members absent before
    // their first POST must appear, while unconfigured rosters must not invent absent
    // validators.
    getValidatorHeartbeats(chain, network, dbType){
        let key = this.key(chain, network, dbType);
        let map = this.validatorHeartbeats.get(key);

        let expected      = this.config['EXPECTED_VALIDATORS'] || [];
        let expectedTotal = expected.length > 0 ? expected.length : null;

        let statusData   = this.getStatus(chain, network, dbType);
        let sourceHeight = (statusData && typeof statusData.block_height === 'number')
            ? statusData.block_height : null;

        let validators = {};
        let unknownCount = 0;
        let total = 0;
        if(map){
            for(let [id, entry] of map){
                // Exclude stale entries from `total` while retaining them in the map.
                // That decrement is the liveness erosion signal; deletion would hide both
                // the outage and last reported height.
                if(entry.status !== 'stale') total++;
                // Above the served tip (it fell on a reorg) is unknown, never caught up.
                let tip = this.servedTip(chain, network, dbType, null);
                let lagBlocks = (sourceHeight !== null && entry.applied_height !== null && (tip === null || entry.applied_height <= tip))
                    ? Math.max(0, sourceHeight - entry.applied_height)
                    : null;
                if(lagBlocks === null) unknownCount++;
                let out = {
                    applied_height:     entry.applied_height,
                    applied_block_time: entry.applied_block_time,
                    last_seen:          new Date(entry.last_seen).toISOString(),
                    lag_blocks:         lagBlocks,
                    // Stale takes precedence; an uncomputable lag is unknown, not zero.
                    // Source height unavailable and heartbeat above tip both make lag unknown.
                    // This prevents either condition from being reported as caught up.
                    status:             entry.status === 'stale' ? 'stale'
                                          : (lagBlocks === null ? 'unknown' : 'known')
                };
                if(entry.status === 'stale' && entry.evicted_at != null)
                    out.evicted_at = new Date(entry.evicted_at).toISOString();
                setOwn(validators, id, out);
            }
        }

        // Fill in roster members that have never reported for this leaf. A stale roster
        // member is already in the map above, so this only adds the never-seen ones.
        for(let id of expected){
            if(Object.hasOwn(validators, id)) continue;
            setOwn(validators, id, {
                applied_height:     null,
                applied_block_time: null,
                last_seen:          null,
                lag_blocks:         null,
                status:             'absent'
            });
        }

        return { validators, total, expected_total: expectedTotal, unknown_count: unknownCount };
    },

    // Keep expired validators stale in place so their last height remains visible.
    // After another TTL, remove unrostered stale IDs to bound caller-controlled growth;
    // retain roster members until a fresh heartbeat overwrites their stale state.

    // A fresh heartbeat replaces the stale record and restores normal status. Roster
    // retention is bounded by configured membership; unrostered caller IDs need eventual
    // removal to keep memory bounded.
    evictStaleValidators(thresholdMs){
        let now = Date.now();
        let expected = new Set(this.config['EXPECTED_VALIDATORS'] || []);
        for(let [key, map] of this.validatorHeartbeats){
            for(let [id, entry] of map){
                if(entry.status === 'stale'){
                    if(!expected.has(id) && entry.evicted_at != null && now - entry.evicted_at > thresholdMs)
                        map.delete(id);
                } else if(now - entry.last_seen > thresholdMs){
                    map.set(id, { ...entry, status: 'stale', evicted_at: now });
                }
            }
            if(map.size === 0)
                this.validatorHeartbeats.delete(key);
        }
    },

    getSubscriberCount(chain, network, dbType){
        if(chain && network){
            let subs = this.subscribers.get(this.key(chain, network, dbType));
            return subs ? subs.size : 0;
        }
        let total = 0;
        for(let subs of this.subscribers.values())
            total += subs.size;
        return total;
    }
};
