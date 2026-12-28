// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md.

'use strict';

// Remote CREATE TABLE text is lexed the way MariaDB reads it under the default
// sql_mode, so a backslash-escaped quote cannot hide a trailing SELECT, LIKE or
// VALUES clause, and the statement that runs is rebuilt from accepted tokens.

const assert = require('assert');
const { validateCreateTableDdl, extractColumnDefinition, extractKeyForColumn } = require('../../../src/util/validation');

const BS = String.fromCharCode(92);
const HOSTILE = {
    backslash_select: "CREATE TABLE `blocks` (`id` int COMMENT 'a" + BS + "'') SELECT * FROM `sync_state` #'",
    backslash_select_dash: "CREATE TABLE `blocks` (\n  `id` int COMMENT 'a" + BS + "''\n) SELECT * FROM `sync_state` -- '",
    backslash_like: "CREATE TABLE `blocks` (`x` int COMMENT 'a" + BS + "'', LIKE `sync_state`) #'",
    backslash_values: "CREATE TABLE `blocks` (`id` int COMMENT 'a" + BS + "'') AS VALUES (1) #'",
    double_quote_select: 'CREATE TABLE `blocks` (`id` int COMMENT "a' + BS + '"") SELECT * FROM `sync_state` #"',
    executable_comment: 'CREATE TABLE `blocks` (`id` int) /*!SELECT * FROM `sync_state`*/',
    mariadb_executable_comment: 'CREATE TABLE `blocks` (`id` int) /*M!100000 SELECT * FROM `sync_state`*/',
    federated_engine: "CREATE TABLE `blocks` (`id` int) ENGINE=FEDERATED CONNECTION='mysql://u@h:3306/db/t'",
    ignore_select: 'CREATE TABLE `blocks` (`id` int) IGNORE SELECT * FROM `sync_state`',
    replace_select: 'CREATE TABLE `blocks` (`id` int) REPLACE SELECT * FROM `sync_state`',
    table_source: 'CREATE TABLE `blocks` (`id` int) TABLE `sync_state`',
    like_in_list: 'CREATE TABLE `blocks` (LIKE `sync_state`)',
    quoted_call_in_check: 'CREATE TABLE `blocks` (`id` int CHECK (`sleep`(1) = 0))',
    quoted_call_in_generated: 'CREATE TABLE `blocks` (`id` text, `x` text GENERATED ALWAYS AS (`load_file`(`id`)) VIRTUAL)',
    quoted_call_in_constraint: 'CREATE TABLE `blocks` (`id` int, CONSTRAINT `c` CHECK (`sleep`(1) = 0))',
    non_transactional_engine: 'CREATE TABLE `blocks` (`id` int) ENGINE=MyISAM',
    data_function_default:'CREATE TABLE `blocks` (`id` text DEFAULT (load_file(0)))',
    bare_comma_action: 'CREATE TABLE `blocks` (`id` int DEFAULT 0, DROP COLUMN `id`)',
    second_statement:'CREATE TABLE `blocks` (`id` int); DROP TABLE `sync_halt`'
};

// A MariaDB SHOW CREATE TABLE rendering that exercises every accepted form.
const CANONICAL = [
    'CREATE TABLE `contract_state` (',
    '  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,',
    '  `state_key` varchar(255) NOT NULL,',
    '  `state_key_bin` varbinary(255) GENERATED ALWAYS AS (`state_key`) VIRTUAL,',
    "  `doc` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL CHECK (json_valid(`doc`)),",
    '  `delta` int(11) NOT NULL DEFAULT -1,',
    '  `amount` decimal(32,8) NOT NULL DEFAULT 0.00000000,',
    "  `kind` enum('a','b''c') NOT NULL DEFAULT 'a' COMMENT 'it''s a kind',",
    '  `updated_at` timestamp NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp(),',
    '  `address_id` bigint(20) unsigned DEFAULT NULL,',
    '  PRIMARY KEY (`id`),',
    '  UNIQUE KEY `uk_state` (`state_key`),',
    '  KEY `ix_prefix` (`state_key`(16)),',
    '  FULLTEXT KEY `meta_search` (`state_key`),',
    '  CONSTRAINT `cs_fk` FOREIGN KEY (`address_id`) REFERENCES `addresses` (`id`) ON DELETE CASCADE',
    ") ENGINE=InnoDB AUTO_INCREMENT=12 DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci ROW_FORMAT=DYNAMIC COMMENT='x'"
].join('\n');

describe('remote CREATE TABLE lexing follows MariaDB default sql_mode', function(){
    for(const [name, sql] of Object.entries(HOSTILE)){
        it('refuses the hostile form ' + name, function(){
            const result = validateCreateTableDdl(sql, 'blocks');
            assert.strictEqual(result.valid, false, JSON.stringify(result));
        });
    }

    it('accepts canonical SHOW CREATE TABLE output with keys, checks and generated columns', function(){
        assert.deepStrictEqual(validateCreateTableDdl(CANONICAL, 'contract_state'), { valid: true });
    });

    it('accepts the balances generated amount column rendered by MariaDB', function(){
        const sql = 'CREATE TABLE `balances` (`amount` varchar(78), `amount_num` decimal(65,18) ' +
            'GENERATED ALWAYS AS (cast(`amount` as decimal(65,18))) VIRTUAL) ENGINE=InnoDB';
        assert.deepStrictEqual(validateCreateTableDdl(sql, 'balances'), { valid: true });
    });

    it('accepts the generated lowercase ticker projection', function(){
        const sql = 'CREATE TABLE `index_tickers` (' +
            '`id` bigint unsigned NOT NULL, ' +
            '`tick` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, ' +
            '`tick_lower` text CHARACTER SET utf8mb4 COLLATE utf8mb4_bin GENERATED ALWAYS AS (lower(`tick`)) VIRTUAL, ' +
            'KEY `tick_lower` (`tick_lower`(250),`id`)' +
            ') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin';
        assert.deepStrictEqual(validateCreateTableDdl(sql, 'index_tickers'), { valid: true });
    });

    it('limits LOWER and LCASE to one same-table column in a generated projection', function(){
        const cases = [
            ['blocks', 'CREATE TABLE `blocks` (`tick` text, `x` text DEFAULT (lower(`tick`)))'],
            ['blocks', 'CREATE TABLE `blocks` (`tick` text, `x` text CHECK (lower(`tick`) = `tick`))'],
            ['index_tickers', 'CREATE TABLE `index_tickers` (`tick` text, `x` text GENERATED ALWAYS AS (lower(`missing`)) VIRTUAL)'],
            ['index_tickers', 'CREATE TABLE `index_tickers` (`tick` text, `x` text GENERATED ALWAYS AS (lower(lower(`tick`))) VIRTUAL)'],
            ['index_tickers', 'CREATE TABLE `index_tickers` (`tick` text, `x` text GENERATED ALWAYS AS (lower(`tick`, `tick`)) VIRTUAL)']
        ];
        for(const [table, sql] of cases)
            assert.strictEqual(validateCreateTableDdl(sql, table).valid, false, sql);

        const lcase = 'CREATE TABLE `index_tickers` (`tick` text, `tick_lower` text ' +
            'GENERATED ALWAYS AS (lcase(`tick`)) VIRTUAL)';
        assert.deepStrictEqual(validateCreateTableDdl(lcase, 'index_tickers'), { valid: true });
    });

    it('keeps cast refused outside the generated decimal shadow form', function(){
        const defaultCast = 'CREATE TABLE `balances` (`amount` decimal(65,18) DEFAULT (cast(1 as decimal(65,18))))';
        const textCast = 'CREATE TABLE `balances` (`amount` text, `copy` text ' +
            'GENERATED ALWAYS AS (cast(`amount` as char(78))) VIRTUAL)';
        assert.strictEqual(validateCreateTableDdl(defaultCast, 'balances').valid, false);
        assert.match(validateCreateTableDdl(textCast, 'balances').reason, /disallowed function: cast/);
    });
});

describe('remote CREATE TABLE is rebuilt from parsed tokens', function(){
    const { parseCreateTableDdl } = require('../../../src/schema/create_table_ddl');

    it('drops comments and rewrites strings so the rebuilt text has no backslash or comment', function(){
        const sql = "CREATE TABLE `blocks` ( -- note\n `id` int COMMENT \"a\"\"b\" /* c */, # d\n `n` int\n) ENGINE=InnoDB;";
        const result = parseCreateTableDdl(sql, 'blocks');
        assert.strictEqual(result.valid, true, result.reason);
        assert.strictEqual(result.sql, "CREATE TABLE `blocks` (\n  `id` int COMMENT 'a\"b',\n  `n` int\n) ENGINE=InnoDB");
    });

    it('keeps every canonical column and key healable from the rebuilt text', function(){
        const result = parseCreateTableDdl(CANONICAL, 'contract_state');
        assert.strictEqual(result.valid, true, result.reason);
        for(const column of ['id', 'state_key', 'state_key_bin', 'delta', 'amount', 'kind', 'updated_at'])
            assert.strictEqual(extractColumnDefinition(result.sql, column), extractColumnDefinition(CANONICAL, column), column);
        assert.deepStrictEqual(extractKeyForColumn(result.sql, 'id'), extractKeyForColumn(CANONICAL, 'id'));
        assert.match(result.sql, /\) ENGINE=InnoDB AUTO_INCREMENT=12 DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_general_ci ROW_FORMAT=DYNAMIC COMMENT='x'$/);
    });

    it('refuses a foreign key into a table outside the replicated set', function(){
        const sql = 'CREATE TABLE `blocks` (`id` int, CONSTRAINT `f` FOREIGN KEY (`id`) REFERENCES `sync_halt` (`id`))';
        assert.match(parseCreateTableDdl(sql, 'blocks', new Set(['blocks'])).reason, /outside the replicated set/);
        assert.strictEqual(parseCreateTableDdl(sql, 'blocks', new Set(['blocks', 'sync_halt'])).valid, true);
    });

    it('refuses strings whose decoded value would need an escape to write back', function(){
        const sql = "CREATE TABLE `blocks` (`id` int COMMENT 'a" + BS + "nb')";
        assert.match(parseCreateTableDdl(sql, 'blocks').reason, /control character or backslash/);
    });
});
