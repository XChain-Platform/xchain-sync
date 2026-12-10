#!/usr/bin/env node

/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 ********************************************************************/

'use strict';

const configModule = require('../src/config');
const HubClient = require('../src/hub/client');
const Database = require('../src/db');
const Utility = require('../src/util');
const { coinTicker } = require('../src/consensus-constants');
const { inspectReplica, resetInspectedReplicas } = require('../src/schema/replica_reset');

const VALID_CHAINS = new Set(['BTC', 'LTC', 'DOGE']);

function usage(){
    return 'Usage: node bin/reset-replica.js --network <name> [--chain <BTC|LTC|DOGE|all>] [--yes]';
}

function parseArgs(argv){
    const options = { chain: 'all', yes: false };
    for(let i = 0; i < argv.length; i++){
        const arg = argv[i];
        if(arg === '--yes'){
            options.yes = true;
        } else if(arg === '--network' || arg === '--chain'){
            if(i + 1 >= argv.length || argv[i + 1].startsWith('--'))
                throw new Error(arg + ' requires a value. ' + usage());
            options[arg.slice(2)] = argv[++i];
        } else {
            throw new Error('Unknown argument: ' + arg + '. ' + usage());
        }
    }
    if(!options.network) throw new Error('--network is required. ' + usage());
    options.network = String(options.network).trim();
    if(!options.network) throw new Error('--network is required. ' + usage());
    options.chain = String(options.chain).trim().toUpperCase();
    if(options.chain !== 'ALL' && !VALID_CHAINS.has(options.chain))
        throw new Error('--chain must be BTC, LTC, DOGE, or all. ' + usage());
    if(options.chain === 'ALL') options.chain = 'all';
    return options;
}

function assertDatabaseConfig(config){
    const missing = ['REPLICA_DB_HOST', 'REPLICA_DB_USER', 'REPLICA_DB_PASS']
        .filter(key => config[key] === undefined || config[key] === null || config[key] === '');
    if(!config.HUB_API_HOST && !config.HUB_VALIDATORS) missing.push('HUB_API_HOST or HUB_VALIDATORS');
    if(missing.length)
        throw new Error('Replica reset needs database discovery and replica credentials. Set: ' + missing.join(', '));
    if(config.REPLICA_DB_READONLY)
        throw new Error('Replica reset cannot run with REPLICA_DB_READONLY enabled. Use the writable replica host.');
}

function selectConfigs(configs, options){
    const network = options.network.toLowerCase();
    return configs.filter(cfg => {
        const ticker = coinTicker(String(cfg.coin));
        return String(cfg.network).toLowerCase() === network &&
            (options.chain === 'all' || ticker === options.chain);
    });
}

function printCounts(write, cfg, result){
    const ticker = coinTicker(String(cfg.coin)) || String(cfg.coin).toUpperCase();
    write(ticker + '/' + cfg.network + '/' + cfg.dbType + ' (' + cfg.db_name + ')');
    for(const row of result.counts) write('  ' + row.table + ': ' + row.count);
}

function databaseFactory(config){
    return cfg => new Database(
        config.REPLICA_DB_HOST,
        config.REPLICA_DB_PORT,
        cfg.db_name,
        config.REPLICA_DB_USER,
        config.REPLICA_DB_PASS,
        new Utility(),
        cfg.dbType
    );
}

async function selectedConfigs(config, options, injected){
    const hub = injected.hub || new HubClient(HubClient.parseEndpoints(config));
    const configs = injected.configs || (await Promise.all([
        hub.getIndexerConfigs(), hub.getDecoderConfigs()
    ])).flat();
    const selected = selectConfigs(configs, options);
    if(selected.length === 0)
        throw new Error('No replica databases found for network ' + options.network +
            (options.chain === 'all' ? '' : ' and chain ' + options.chain) + '.');
    return selected;
}

// Every selected database is inspected before any is reset, so one refusal stops
// the whole run with nothing deleted anywhere.
async function inspectAll(targets, write, yes){
    const refusals = [];
    for(const target of targets){
        target.inspected = await inspectReplica(target.db);
        printCounts(write, target.cfg, target.inspected);
        if(target.inspected.refusal) refusals.push(target.inspected.refusal);
        if(!yes) write(target.inspected.refusal
            ? '  dry run: no rows deleted; --yes would refuse: ' + target.inspected.refusal
            : '  dry run: no rows deleted; rerun with --yes to reset');
    }
    if(yes && refusals.length)
        throw new Error('Replica reset refused; nothing was deleted. ' + refusals.join('. '));
}

async function main(argv, injected = {}){
    const options = parseArgs(argv);
    const config = injected.config || configModule.getConfig();
    assertDatabaseConfig(config);

    const write = injected.write || (line => console.log(line));
    const selected = await selectedConfigs(config, options, injected);
    const makeDatabase = injected.makeDatabase || databaseFactory(config);
    const targets = selected.map(cfg => ({ cfg, db: makeDatabase(cfg) }));
    try {
        await inspectAll(targets, write, options.yes);
        if(options.yes){
            await resetInspectedReplicas(targets);
            for(const target of targets) write(target.cfg.db_name + ': reset complete');
        }
    } finally {
        for(const target of targets) await target.db.close();
    }
    return { selected: selected.length, deleted: options.yes };
}

if(require.main === module){
    main(process.argv.slice(2)).catch(error => {
        console.error('reset-replica: ' + error.message);
        process.exitCode = 1;
    });
}

module.exports = { usage, parseArgs, assertDatabaseConfig, selectConfigs, main };
