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
const validation = require('../../../src/util/validation');

const SAMPLE_DDL = [
    'CREATE TABLE `balances` (',
    '  `id` int(11) NOT NULL AUTO_INCREMENT,',
    '  `address` varchar(255) NOT NULL,',
    "  `amount` decimal(30,8) NOT NULL DEFAULT '0',",
    "  `kind` enum('a','b','c') DEFAULT NULL,",
    '  `block_index` int(11) NOT NULL,',
    '  PRIMARY KEY (`id`),',
    '  UNIQUE KEY `uniq_addr` (`address`),',
    '  KEY `idx_block` (`block_index`)',
    ') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4'
].join('\n');

describe('validation', function(){

    // ── extractColumnDefinition ──

    describe('extractColumnDefinition', function(){

        it('returns the backtick-quoted name plus definition, comma stripped', function(){
            let def = validation.extractColumnDefinition(SAMPLE_DDL, 'address');
            assert.strictEqual(def, '`address` varchar(255) NOT NULL');
        });

        it('preserves commas inside the type definition', function(){
            let def = validation.extractColumnDefinition(SAMPLE_DDL, 'amount');
            assert.strictEqual(def, "`amount` decimal(30,8) NOT NULL DEFAULT '0'");
        });

        it('handles enum definitions with embedded commas and quotes', function(){
            let def = validation.extractColumnDefinition(SAMPLE_DDL, 'kind');
            assert.strictEqual(def, "`kind` enum('a','b','c') DEFAULT NULL");
        });

        it('returns null for a column that is not present', function(){
            assert.strictEqual(validation.extractColumnDefinition(SAMPLE_DDL, 'missing'), null);
        });

        it('does not match a constraint identifier as a column', function(){
            assert.strictEqual(validation.extractColumnDefinition(SAMPLE_DDL, 'uniq_addr'), null);
            assert.strictEqual(validation.extractColumnDefinition(SAMPLE_DDL, 'idx_block'), null);
        });
    });
});

describe('validation remote column grammar', function(){
    function definition(line){
        return validation.extractColumnDefinition('CREATE TABLE `t` (\n  ' + line + '\n)', line.slice(1, line.indexOf('`', 1)));
    }

    it('rejects quote, escape, comment and generated-expression action smuggling', function(){
        const hostile = [
            '`evil` int COMMENT "(" , DROP COLUMN `block_index`',
            "`evil` int COMMENT '\\'' , DROP COLUMN `block_index`",
            '`evil` int /* ( */ , DROP COLUMN `block_index`',
            '`evil` int # comment',
            '`evil` int -- comment',
            '`evil` int /*!50000 NOT NULL */',
            '`evil` int AS (a+b) VIRTUAL',
            "`evil` int COMMENT 'unterminated",
            '`evil` mystery_type'
        ];
        for(const line of hostile) assert.strictEqual(definition(line), null, line);
    });

    it('rebuilds supported column definitions without changing their meaning', function(){
        const safe = [
            '`id` bigint(20) unsigned NOT NULL AUTO_INCREMENT',
            '`code` mediumtext CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL',
            '`updated` datetime NOT NULL DEFAULT current_timestamp() ON UPDATE current_timestamp()',
            '`flag` tinyint(1) NOT NULL DEFAULT 0',
            "`amt` decimal(60,0) DEFAULT '0'",
            '`state_key_bin` varchar(256) CHARACTER SET utf8 COLLATE utf8_bin GENERATED ALWAYS AS (state_key) VIRTUAL'
        ];
        for(const line of safe) assert.strictEqual(definition(line), line, line);
    });

    it('round-trips a generated column in the quoted form SHOW CREATE TABLE prints', function(){
        const line = '`state_key_bin` varchar(256) CHARACTER SET utf8mb3 COLLATE utf8mb3_bin ' +
            'GENERATED ALWAYS AS (`state_key`) VIRTUAL';
        assert.strictEqual(definition(line + ','), line);
        assert.strictEqual(definition('`state_key_bin` varchar(256) GENERATED ALWAYS AS (`a` + 1) VIRTUAL'), null);
    });

    it('round-trips the balances generated amount column rendered by MariaDB', function(){
        const line = '`amount_num` decimal(65,18) GENERATED ALWAYS AS ' +
            '(cast(`amount` as decimal(65,18))) VIRTUAL';
        assert.strictEqual(definition(line + ','), line);
    });

    it('keeps other generated cast expressions refused', function(){
        const unsafe = [
            '`amount_num` decimal(65,18) GENERATED ALWAYS AS (cast(`amount` as char(78))) VIRTUAL',
            '`amount_num` decimal(65,18) GENERATED ALWAYS AS (cast(load_file(`amount`) as decimal(65,18))) VIRTUAL',
            '`amount_num` decimal(65,18) GENERATED ALWAYS AS (cast(amount as decimal(65,18))) VIRTUAL'
        ];
        for(const line of unsafe) assert.strictEqual(definition(line), null, line);
    });
});

describe('validation', function(){

    describe('extractColumnDefinition', function(){

        it('rejects a line carrying a smuggled second statement', function(){
            let hostile = [
                'CREATE TABLE `t` (',
                '  `x` int(11) NOT NULL; DROP TABLE users,',
                '  PRIMARY KEY (`x`)',
                ') ENGINE=InnoDB'
            ].join('\n');
            assert.strictEqual(validation.extractColumnDefinition(hostile, 'x'), null);
        });

        it('rejects a multi-action ALTER smuggled via a bare comma (DROP COLUMN)', function(){
            let hostile = [
                'CREATE TABLE `t` (',
                '  `evil` int DEFAULT 0, DROP COLUMN balance,',
                '  PRIMARY KEY (`id`)',
                ') ENGINE=InnoDB'
            ].join('\n');
            assert.strictEqual(validation.extractColumnDefinition(hostile, 'evil'), null);
        });

        it('rejects a bare comma smuggling ADD COLUMN', function(){
            let hostile = [
                'CREATE TABLE `t` (',
                '  `evil` int DEFAULT 0, ADD COLUMN extra INT,',
                '  PRIMARY KEY (`id`)',
                ') ENGINE=InnoDB'
            ].join('\n');
            assert.strictEqual(validation.extractColumnDefinition(hostile, 'evil'), null);
        });
    });
});

describe('validation', function(){

    describe('extractColumnDefinition', function(){

        it('rejects a bare comma smuggling RENAME COLUMN', function(){
            let hostile = [
                'CREATE TABLE `t` (',
                '  `evil` int DEFAULT 0, RENAME COLUMN x TO y,',
                '  PRIMARY KEY (`id`)',
                ') ENGINE=InnoDB'
            ].join('\n');
            assert.strictEqual(validation.extractColumnDefinition(hostile, 'evil'), null);
        });

        it('still accepts a precision type whose only commas are inside parens', function(){
            let ddl = [
                'CREATE TABLE `t` (',
                "  `amount` decimal(18,8) NOT NULL DEFAULT '0',",
                '  PRIMARY KEY (`id`)',
                ') ENGINE=InnoDB'
            ].join('\n');
            assert.strictEqual(
                validation.extractColumnDefinition(ddl, 'amount'),
                "`amount` decimal(18,8) NOT NULL DEFAULT '0'"
            );
        });

        it('returns null for non-string input', function(){
            assert.strictEqual(validation.extractColumnDefinition(null, 'x'), null);
            assert.strictEqual(validation.extractColumnDefinition(SAMPLE_DDL, null), null);
        });
    });
});
