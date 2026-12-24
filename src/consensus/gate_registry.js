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
 * XChain Sync activation registry entry. Shared rows are loaded from the
 * byte-twin part files, then the sync-only consensus constants are added.
 * Regtest arming is applied at read time from process.env.
 *
 ********************************************************************/

'use strict';

const coins = require('../coins');
const core = require('./gate_registry/core.js');
const { registerRows } = require('./gate_registry/shared_rows.js');

// The SHARED block, loaded for effect: each part queues its rows into
// shared_rows.js as it loads; registerRows() below replays them, in part
// order, into the one registry and installs the venue's regtest arming as
// its read overlay.
require('./gate_registry/shared_rows_1.js');
require('./gate_registry/shared_rows_2.js');
require('./gate_registry/shared_rows_3.js');
require('./gate_registry/shared_rows_4.js');
require('./gate_registry/shared_rows_5.js');
require('./gate_registry/shared_rows_6.js');

const { registry } = core;
registerRows(registry, process.env);

// SYNC-ONLY GATES
function activationDelays() {
    const table = {};
    for (const tick of coins.ALLOWED_COINS) {
        table[tick] = coins.getCoinConfig(tick, 'mainnet').STAKING.ACTIVATION_DELAY_BLOCKS;
    }
    return table;
}

function stakeCapabilities() {
    const table = {};
    const capabilities = coins.getCoinConfig('BTC', 'mainnet').STAKING.CAPABILITIES;
    for (const name of Object.keys(capabilities)) table[name] = capabilities[name].MIN_STAKE;
    return table;
}

registry.addGate('consensus-constants.ACTIVATION_DELAY_BLOCKS_BY_COIN', 'constant', activationDelays());
registry.addGate('consensus-constants.BTC_STAKE_CAPABILITIES', 'constant', stakeCapabilities());
registry.addGate('consensus-constants.GAS_TICK', 'constant', 'XCHAIN');
registry.addGate('consensus-constants.VALIDATOR_QUERY_LIMIT', 'constant', coins.getCoinConfig('BTC', 'mainnet').VALIDATOR_QUERY_LIMIT);
registry.addGate('issue_no_tx_replay_activation.ISSUE_NO_TX_REPLAY_ACTIVATION', 'height', {
    mainnet: core.UNARMED,
    'BTC:mainnet': 982200,
    'LTC:mainnet': 3238700,
    'DOGE:mainnet': 6519700,
    testnet: core.UNARMED,
    'BTC:testnet': 168720,
    'LTC:testnet': 5175540,
    'DOGE:testnet': 68215100,
    regtest: 0,
});
registry.addGate('launch_validator_set.LAUNCH_VALIDATOR_SET_ACTIVATION', 'height', {
    mainnet: 980200,
    testnet: core.UNPINNED,
    regtest: core.UNPINNED,
});
registry.addGate('launch_validator_set.LAUNCH_VALIDATOR_SET_LIFT_HEIGHT', 'height', {
    mainnet: core.UNARMED,
    'BTC:mainnet': 982500,
    'LTC:mainnet': 3239840,
    'DOGE:mainnet': 6522580,
    testnet: 0,
    'BTC:testnet': 0,
    'LTC:testnet': 0,
    'DOGE:testnet': 0,
    regtest: 0,
});
registry.addGate('launch_validator_set.MAINNET_LAUNCH_VALIDATOR_PUBKEYS', 'constant', [
    '61bbd679551e9c61e5a60efb21cb4014b26d4d58f331687c1f436b1604278bb3',
    '561d8500315b6b6d08d43008bd53b63362f7bf8e29d8a84a7cca4d13df1cda82',
    '3e57aea273a4dd4b8a437b5adc063a30430c5690f43f549d38051e04f20e2a3c',
    '7c5bc075de5a401873efc349696d8d448e37430d3d4b0a0b5e0cee4a50d53005',
    '7c0ed53b32fde969a44e03e6538f95994de32c27ecdb69409a287e5e3026ca36',
]);

module.exports = {
    get: (key) => registry.get(key),
    copy: (key) => registry.copy(key),
    has: (key) => registry.has(key),
    keys: () => registry.keys(),
    rows: () => registry.rows(),
    activeAt: (key, network, coin, height, time) => registry.activeAt(key, network, coin, height, time),
    UNARMED: core.UNARMED,
    UNPINNED: core.UNPINNED,
    RegistryMissError: core.RegistryMissError,
};
