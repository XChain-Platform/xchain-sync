// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

const assert = require('assert');
const ClientProcess = require('../../e2e/helpers/clientProcess');

function deferred(){
    let resolve, reject;
    const promise = new Promise((resolvePromise, rejectPromise) => {
        resolve = resolvePromise;
        reject = rejectPromise;
    });
    return { promise, resolve, reject };
}

async function passEventLoopTurn(){
    await Promise.resolve();
    await Promise.resolve();
    await new Promise(resolve => setImmediate(resolve));
}

function processWithDrain(drain){
    const client = Object.create(ClientProcess.prototype);
    client.sync = {
        _catchUpInFlight: null,
        stop: () => drain,
        withApplyLock: async callback => callback()
    };
    return client;
}

describe('ClientProcess.stop drain', function(){
    it('does not resolve while the ClientSync drain is pending', async function(){
        const drain = deferred();
        const stop = processWithDrain(drain.promise).stop();
        let settled = false;
        stop.finally(() => { settled = true; });

        await passEventLoopTurn();
        assert.strictEqual(settled, false);

        drain.resolve();
        await stop;
        assert.strictEqual(settled, true);
    });

    it('propagates an unexpected ClientSync drain rejection', async function(){
        const drain = deferred();
        drain.promise.catch(() => {});
        const stop = processWithDrain(drain.promise).stop();
        const failure = new Error('unexpected drain failure');

        drain.reject(failure);

        await assert.rejects(stop, failure);
    });

    it('finishes a writer before truncate-after-stop can begin', async function(){
        const order = [];
        const drain = deferred();
        drain.promise.then(() => order.push('writer'));
        const stop = processWithDrain(drain.promise).stop();
        const truncate = stop.then(() => order.push('truncate'));

        await passEventLoopTurn();
        drain.resolve();
        await truncate;

        assert.deepStrictEqual(order, ['writer', 'truncate']);
    });
});
