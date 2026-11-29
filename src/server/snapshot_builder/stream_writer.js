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
 * XChain Sync - Snapshot Stream Writer
 * Backpressure and client-abort handling for gzip snapshot streams. The
 * BigInt-safe JSON replacer every row write shares lives in src/util/wire_codec.js.
 *
 ********************************************************************/

const { once } = require('events');

const STREAM_IDLE_TIMEOUT_MS = 30000;
const MAX_STREAMS_PER_IP = 2;
const activeStreamsByIp = new Map();

function clientIp(res){
    if(res && res.req && res.req.ip) return res.req.ip;
    if(res && res.req && res.req.socket) return res.req.socket.remoteAddress;
    return undefined;
}

// Guards a gzip snapshot stream against a slow or vanished reader. The snapshot
// routes are unauthenticated behind only a per-IP/hr limiter, so a half-open
// reader that never drains would otherwise (a) buffer the entire snapshot in the
// server's RAM and (b) pin the REPEATABLE READ connection open the whole time,
// bloating InnoDB undo history; a few concurrent slow reads exhaust the pool and
// push the source toward OOM. write() applies real backpressure - it awaits
// 'drain' when the gzip buffer fills instead of writing unconditionally - and
// rejects with an aborted-tagged error the moment the client disconnects, so the
// caller tears the read snapshot down rather than blocking on a drain that will
// never come.
class SnapshotStreamWriter {
    constructor(gzip, res, options){
        this.gzip = gzip;
        this.aborted = false;
        this.abortReason = null;
        this.abortController = new AbortController();
        this.response = res;
        this.idleTimeoutMs = options && options.idleTimeoutMs !== undefined
            ? options.idleTimeoutMs : STREAM_IDLE_TIMEOUT_MS;
        this.ip = clientIp(res);
        this.clientSlotHeld = false;
        this.detached = false;
        // A disconnect fires 'close' on the response before the stream drains.
        // Flag it, wake any pending drain wait (via the abort signal), and destroy
        // the gzip stream so its buffered chunks are freed.
        this.onClose = () => this.abort('client disconnect');
        // A gzip error (e.g. a write after the piped socket died) must also release
        // a pending drain wait rather than hang it, and must not throw unhandled.
        this.onError = () => this.abort('stream failure', true);
        res.once('close', this.onClose);
        gzip.once('error', this.onError);
        if(!this.claimClientSlot()) this.abort('per-IP stream limit exceeded', true);
    }

    claimClientSlot(){
        if(!this.ip) return true;
        const active = activeStreamsByIp.get(this.ip) || 0;
        if(active >= MAX_STREAMS_PER_IP) return false;
        activeStreamsByIp.set(this.ip, active + 1);
        this.clientSlotHeld = true;
        return true;
    }

    releaseClientSlot(){
        if(!this.clientSlotHeld) return;
        this.clientSlotHeld = false;
        const active = activeStreamsByIp.get(this.ip) || 0;
        if(active <= 1) activeStreamsByIp.delete(this.ip);
        else activeStreamsByIp.set(this.ip, active - 1);
    }

    abort(reason, destroyResponse){
        if(this.aborted) return;
        this.aborted = true;
        this.abortReason = reason || 'client disconnect';
        this.releaseClientSlot();
        this.abortController.abort();
        if(!this.gzip.destroyed) this.gzip.destroy();
        if(destroyResponse && typeof this.response.destroy === 'function' && !this.response.destroyed)
            this.response.destroy();
    }

    abortError(){
        const e = new Error('snapshot stream aborted: ' + (this.abortReason || 'client disconnect'));
        e.aborted = true;
        e.reason = this.abortReason;
        return e;
    }

    // Write one chunk, applying backpressure. Resolves once the chunk is accepted
    // (immediately if the buffer has room, else after 'drain'). Rejects with an
    // aborted-tagged error if the client has gone away, so the caller stops.
    async write(chunk){
        if(this.aborted) throw this.abortError();
        // write() returns false when the internal buffer crosses the high-water
        // mark: pause and wait for 'drain' so we never outrun a slow reader.
        if(this.gzip.write(chunk)) return;
        const idleTimer = setTimeout(() => this.abort('idle timeout', true), this.idleTimeoutMs);
        if(typeof idleTimer.unref === 'function') idleTimer.unref();
        try {
            await once(this.gzip, 'drain', { signal: this.abortController.signal });
        } catch(e){
            // AbortError (client closed) or a gzip error surfaced by once(): either
            // way the stream is gone, so report it as an abort.
            throw this.abortError();
        } finally {
            clearTimeout(idleTimer);
        }
    }

    // Normal completion: detach the disconnect handlers and flush-close the stream.
    finish(){
        this.detach();
        this.releaseClientSlot();
        if(!this.gzip.destroyed) this.gzip.end();
    }

    // Error/abort teardown: detach handlers and drop any buffered output.
    dispose(){
        this.detach();
        this.releaseClientSlot();
        if(!this.gzip.destroyed) this.gzip.destroy();
    }

    detach(){
        if(this.detached) return;
        this.detached = true;
        this.response.removeListener('close', this.onClose);
        this.gzip.removeListener('error', this.onError);
    }
}

module.exports = { SnapshotStreamWriter, STREAM_IDLE_TIMEOUT_MS, MAX_STREAMS_PER_IP };
