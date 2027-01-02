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
 * The replicated credits and escrows tables, read by the source-side forward
 * channel that carries unstake cooldown refunds and their escrow releases: both
 * land in the block where the cooldown MATURES, which is not the block that
 * created the unstake, so a block-scoped read of the unstake never reaches them.
 *
 * Every finder joins the row to its unstake on the unstake's own action_index, so
 * it matches only LEGACY-attributed maturities. Once the indexer's
 * UNSTAKE_COOLDOWN_COMPLETION_ACTION is active, the refund and release sit under a
 * synthetic UNSTAKE action at the maturity block and the finders return nothing for
 * them (server/cooldown_credits.js explains the split).
 *
 * A Database mixin: every method below is installed on Database.prototype by
 * db/index.js, so `this` is the Database instance and call sites are unchanged.
 *
 ********************************************************************/

// An incremental snapshot passes the first action index its base window
// streams. Rows at or above it already ride that stream, so the snapshot asks
// only for the backdated rows below it; with no bound no predicate is added.
function belowActionIndex(alias, bound, args){
    if(bound === null || bound === undefined) return "";
    args.push(bound);
    return " AND " + alias + ".action_index < ?";
}

module.exports = {

    async findDeferredCapabilityCooldownCredits(gasTick, completedStatusId, blockIndex, conn){
        return await this.doQuery(
            "SELECT c.* FROM credits c " +
            "JOIN unstakes u ON u.action_index = c.action_index AND u.source_id = c.address_id " +
            "JOIN actions a ON a.action_index = u.action_index " +
            "JOIN index_tickers g ON g.id = c.tick_id AND g.tick = ? " +
            "WHERE u.status_id = ? AND a.block_index = ? AND u.cooldown_end_block > ?",
            [gasTick, completedStatusId, blockIndex, blockIndex], conn);
    },

    async findDeferredContractCooldownCredits(completedStatusId, blockIndex, conn){
        return await this.doQuery(
            "SELECT c.* FROM credits c " +
            "JOIN contract_unstakes cu ON cu.action_index = c.action_index AND cu.source_id = c.address_id AND cu.tick_id = c.tick_id " +
            "JOIN actions a ON a.action_index = cu.action_index " +
            "WHERE cu.status_id = ? AND a.block_index = ? AND cu.cooldown_end_block > ?",
            [completedStatusId, blockIndex, blockIndex], conn);
    },

    async findDeferredCapabilityCooldownEscrows(gasTick, completedStatusId, blockIndex, conn){
        return await this.doQuery(
            "SELECT e.* FROM escrows e " +
            "JOIN unstakes u ON u.action_index = e.action_index AND u.source_id = e.address_id " +
            "JOIN actions a ON a.action_index = u.action_index " +
            "JOIN index_tickers g ON g.id = e.tick_id AND g.tick = ? " +
            "WHERE u.status_id = ? AND a.block_index = ? AND u.cooldown_end_block > ? " +
            "AND CAST(e.amount AS DECIMAL(60,18)) < 0",
            [gasTick, completedStatusId, blockIndex, blockIndex], conn);
    },

    async findDeferredContractCooldownEscrows(completedStatusId, blockIndex, conn){
        return await this.doQuery(
            "SELECT e.* FROM escrows e " +
            "JOIN contract_unstakes cu ON cu.action_index = e.action_index AND cu.source_id = e.address_id AND cu.tick_id = e.tick_id " +
            "JOIN actions a ON a.action_index = cu.action_index " +
            "WHERE cu.status_id = ? AND a.block_index = ? AND cu.cooldown_end_block > ? " +
            "AND CAST(e.amount AS DECIMAL(60,18)) < 0",
            [completedStatusId, blockIndex, blockIndex], conn);
    },

    /**
     * Refund credits for capability unstakes whose cooldown matured in this
     * window. A capability refund is paid in GAS, so the tick is matched by
     * symbol, and the credit is tied back to its unstake by the unstake's own
     * action index and source address.
     *
     * @param {string} gasTick           the GAS tick symbol
     * @param {number} completedStatusId the status id an unstake carries once complete
     * @param {number} from              first block of the window, inclusive
     * @param {number} to                last block of the window, inclusive
     * @param {object} [conn]            a connection to read on, when the caller holds one
     * @param {number} [beforeActionIndex] only rows whose action_index is below this
     * @returns {Promise<object[]>} the driver's row array
     */
    async findMaturedCapabilityCooldownCredits(gasTick, completedStatusId, from, to, conn, beforeActionIndex){
        let args = [gasTick, completedStatusId, from, to];
        return await this.doQuery(
            "SELECT c.* FROM credits c " +
            "JOIN unstakes u ON u.action_index = c.action_index AND u.source_id = c.address_id " +
            "JOIN index_tickers g ON g.id = c.tick_id AND g.tick = ? " +
            "WHERE u.status_id = ? AND u.cooldown_end_block BETWEEN ? AND ?" +
            belowActionIndex('c', beforeActionIndex, args),
            args, conn);
    },

    /**
     * Refund credits for contract unstakes whose cooldown matured in this
     * window. A contract refund is paid in the unstake's OWN tick, so the tick
     * is part of the join rather than looked up by symbol.
     *
     * @param {number} completedStatusId the status id an unstake carries once complete
     * @param {number} from              first block of the window, inclusive
     * @param {number} to                last block of the window, inclusive
     * @param {object} [conn]            a connection to read on, when the caller holds one
     * @param {number} [beforeActionIndex] only rows whose action_index is below this
     * @returns {Promise<object[]>} the driver's row array
     */
    async findMaturedContractCooldownCredits(completedStatusId, from, to, conn, beforeActionIndex){
        let args = [completedStatusId, from, to];
        return await this.doQuery(
            "SELECT c.* FROM credits c " +
            "JOIN contract_unstakes cu ON cu.action_index = c.action_index AND cu.source_id = c.address_id AND cu.tick_id = c.tick_id " +
            "WHERE cu.status_id = ? AND cu.cooldown_end_block BETWEEN ? AND ?" +
            belowActionIndex('c', beforeActionIndex, args),
            args, conn);
    },

    /**
     * Escrow releases for capability unstakes whose cooldown matured in this
     * window: the negative GAS row written beside each refund credit, under the
     * same backdated action index, to release the bond the stake locked. The
     * unstake action itself writes no escrow, so these joins reach only releases.
     *
     * @param {string} gasTick           the GAS tick symbol
     * @param {number} completedStatusId the status id an unstake carries once complete
     * @param {number} from              first block of the window, inclusive
     * @param {number} to                last block of the window, inclusive
     * @param {object} [conn]            a connection to read on, when the caller holds one
     * @param {number} [beforeActionIndex] only rows whose action_index is below this
     * @returns {Promise<object[]>} the driver's row array
     */
    async findMaturedCapabilityCooldownEscrows(gasTick, completedStatusId, from, to, conn, beforeActionIndex){
        let args = [gasTick, completedStatusId, from, to];
        return await this.doQuery(
            "SELECT e.* FROM escrows e " +
            "JOIN unstakes u ON u.action_index = e.action_index AND u.source_id = e.address_id " +
            "JOIN index_tickers g ON g.id = e.tick_id AND g.tick = ? " +
            "WHERE u.status_id = ? AND u.cooldown_end_block BETWEEN ? AND ?" +
            belowActionIndex('e', beforeActionIndex, args),
            args, conn);
    },

    /**
     * Escrow releases for contract unstakes whose cooldown matured in this
     * window, in the unstake's OWN tick, paired with each contract refund credit.
     *
     * @param {number} completedStatusId the status id an unstake carries once complete
     * @param {number} from              first block of the window, inclusive
     * @param {number} to                last block of the window, inclusive
     * @param {object} [conn]            a connection to read on, when the caller holds one
     * @param {number} [beforeActionIndex] only rows whose action_index is below this
     * @returns {Promise<object[]>} the driver's row array
     */
    async findMaturedContractCooldownEscrows(completedStatusId, from, to, conn, beforeActionIndex){
        let args = [completedStatusId, from, to];
        return await this.doQuery(
            "SELECT e.* FROM escrows e " +
            "JOIN contract_unstakes cu ON cu.action_index = e.action_index AND cu.source_id = e.address_id AND cu.tick_id = e.tick_id " +
            "WHERE cu.status_id = ? AND cu.cooldown_end_block BETWEEN ? AND ?" +
            belowActionIndex('e', beforeActionIndex, args),
            args, conn);
    },

    /**
     * The current tokens row of every tick a credit, debit or escrow touched in
     * this window, which is exactly the set whose supply may have moved. Each
     * ledger table joins actions on its own and the tick ids are UNIONed, so the
     * block-range predicate drives from actions into each table's index instead of
     * materializing all three ledgers first. UNION, not UNION ALL, keeps the tick
     * set distinct.
     * The UNION is a derived table that drives the join: inside IN (...) MariaDB
     * runs it again for every tokens row. ORDER BY keeps rows in tokens id order.
     *
     * @param {number} from   first block of the window, inclusive
     * @param {number} to     last block of the window, inclusive
     * @param {object} [conn] a connection to read on, when the caller holds one
     * @returns {Promise<object[]>} the driver's row array
     */
    async findLedgerTouchedTokens(from, to, conn){
        return await this.doQuery(
            "SELECT t.* FROM (" +
                "SELECT c.tick_id FROM credits c JOIN actions a ON a.action_index = c.action_index " +
                    "WHERE a.block_index BETWEEN ? AND ? AND c.tick_id IS NOT NULL " +
                "UNION " +
                "SELECT d.tick_id FROM debits d JOIN actions a ON a.action_index = d.action_index " +
                    "WHERE a.block_index BETWEEN ? AND ? AND d.tick_id IS NOT NULL " +
                "UNION " +
                "SELECT e.tick_id FROM escrows e JOIN actions a ON a.action_index = e.action_index " +
                    "WHERE a.block_index BETWEEN ? AND ? AND e.tick_id IS NOT NULL" +
            ") u JOIN `tokens` t ON t.tick_id = u.tick_id ORDER BY t.id",
            [from, to, from, to, from, to], conn);
    },

};
