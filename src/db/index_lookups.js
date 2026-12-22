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
 * The index lookup tables a forward payload is hydrated from: the transaction
 * and address index rows a block references by id, and the public keys held by
 * the addresses it references, plus the markets stamps the equal-tip refresh
 * compares against a full dump. Every query takes an id list whose length is
 * only known at run time, so its placeholders are built per call.
 *
 * A Database mixin: every method below is installed on Database.prototype by
 * db/index.js, so `this` is the Database instance and call sites are unchanged.
 *
 ********************************************************************/

module.exports = {

    /**
     * Index transaction rows for a set of ids.
     *
     * @param {Array<number>} ids distinct index_transactions ids, at least one
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findIndexTransactionsByIds(ids, conn){
        return await this.doQuery("SELECT * FROM index_transactions WHERE id IN (" + ids.map(() => '?').join(',') + ")", ids, conn);
    },

    /**
     * Index address rows for a set of ids.
     *
     * @param {Array<number>} ids distinct index_addresses ids, at least one
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findIndexAddressesByIds(ids, conn){
        return await this.doQuery("SELECT * FROM index_addresses WHERE id IN (" + ids.map(() => '?').join(',') + ")", ids, conn);
    },

    /**
     * Every public key held by any of a set of addresses.
     *
     * @param {Array<number>} ids address ids, at least one
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findPubkeysByAddressIds(ids, conn, opts){
        const columns = opts && opts.addressIdOnly ? 'address_id' : '*';
        const queryOpts = opts && opts.rethrow ? { rethrow: true } : undefined;
        const query = "SELECT " + columns + " FROM pubkeys WHERE address_id IN (" +
            ids.map(() => '?').join(',') + ")";
        return queryOpts ? await this.doQuery(query, ids, conn, queryOpts)
            : await this.doQuery(query, ids, conn);
    },

    /**
     * The identity and refresh stamp of each listed markets row the replica holds.
     * markets is the source's per-pair price and 24h aggregate, recomputed in place
     * and shipped only as a full-dump snapshot table.
     *
     * @param {Array<number|string>} ids markets ids, at least one
     * @returns {Promise<object[]>} the driver's row array, rows of
     *   { id, tick1_id, tick2_id, coin1_id, coin2_id, last_updated }
     */
    async findMarketStampsByIds(ids){
        return await this.doQuery(
            'SELECT id, tick1_id, tick2_id, coin1_id, coin2_id, last_updated FROM markets WHERE id IN (' +
                ids.map(() => '?').join(',') + ')', ids, undefined, { rethrow: true });
    },

    /**
     * The address string for each of a set of index_addresses ids.
     *
     * @param {Array<number>} aIn distinct index_addresses ids, at least one
     * @returns {Promise<object[]>} the driver's row array, rows of { id, address }
     */
    async findIndexAddressTextByIds(aIn){
        return await this.doQuery(
            'SELECT id, address FROM index_addresses WHERE id IN (' + aIn.map(() => '?').join(',') + ')', aIn);
    },

    /**
     * The tick string for each of a set of index_tickers ids.
     *
     * @param {Array<number>} tIn distinct index_tickers ids, at least one
     * @returns {Promise<object[]>} the driver's row array, rows of { id, tick }
     */
    async findIndexTickTextByIds(tIn){
        return await this.doQuery(
            'SELECT id, tick FROM index_tickers WHERE id IN (' + tIn.map(() => '?').join(',') + ')', tIn);
    },

    /**
     * One page of an append-only lookup table after an id cursor.
     *
     * @param {string} table
     * @param {string} col the cursor column
     * @param {number} after the last cursor value already read
     * @param {number} limit the page size
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findLookupPageAfter(table, col, after, limit, conn){
        return await this.doQueryStrict(
            "SELECT * FROM `" + table + "` WHERE `" + col + "` > ? ORDER BY `" + col + "` ASC LIMIT ?",
            [after, limit],
            conn
        );
    },

    /**
     * The current tokens row of every tick with a valid `issues` row in this
     * window. `issues` stores every ISSUE, valid or not, and only a valid one
     * reaches createToken, so the status join keeps an invalid edit from
     * re-emitting a row that never changed. Read by the updated_rows tokens-EDIT
     * class (src/server/updated_rows/token_rows.js).
     *
     * @param {number} from   first block of the window, inclusive
     * @param {number} to     last block of the window, inclusive
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findEditedTokens(from, to, conn){
        return await this.doQuery(
            "SELECT t.* FROM `tokens` t WHERE t.tick_id IN (" +
                "SELECT i.tick_id FROM issues i " +
                    "JOIN actions a ON a.action_index = i.action_index " +
                    "JOIN index_statuses s ON s.id = i.status_id AND s.status = 'valid' " +
                    "WHERE a.block_index BETWEEN ? AND ? AND i.tick_id IS NOT NULL)",
            [from, to], conn);
    },

};

if(require.main === module){
    Promise.all([import('node:assert'), import('node:test')]).then(([{ default: assert }, { default: test }]) => {
        test('findLookupPageAfter propagates a source error mid-walk', async function(){
            const sourceError = new Error('transient source failure');
            let reads = 0;
            const db = {
                async doQuery(){
                    reads++;
                    return reads === 1 ? [{ id: 1 }] : [];
                },
                async doQueryStrict(){
                    reads++;
                    if(reads === 1) return [{ id: 1 }];
                    throw sourceError;
                }
            };

            const firstPage = await module.exports.findLookupPageAfter.call(
                db, 'index_addresses', 'id', 0, 1
            );
            assert.deepStrictEqual(firstPage, [{ id: 1 }]);
            await assert.rejects(
                module.exports.findLookupPageAfter.call(db, 'index_addresses', 'id', 1, 1),
                (error) => error === sourceError
            );
            assert.strictEqual(reads, 2);
        });
    });
}
