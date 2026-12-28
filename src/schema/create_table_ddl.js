/********************************************************************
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
 ********************************************************************/

'use strict';

// Parse remote CREATE TABLE text the way MariaDB lexes it under the default
// sql_mode, accept only a plain column list followed by allowlisted table
// options, and rebuild the statement from the accepted tokens. The rebuilt text
// holds no comments, no backslashes and only single-quoted strings, so it lexes
// the same under every sql_mode and the remote spelling never reaches the server.

const PUNCT = ['<=>', '<=', '>=', '<>', '!=', '(', ')', ',', '=', '<', '>', '+', '-', '*', '/', ';'];
const ESCAPES = { '0': '\0', b: '\b', n: '\n', r: '\r', t: '\t', Z: '\x1a', '%': '\\%', _: '\\_' };
const ITEM_KEYWORDS = new Set(['primary', 'unique', 'key', 'index', 'fulltext', 'spatial', 'constraint', 'foreign', 'check']);
const BODY_DENY = new Set(['select', 'like', 'values', 'table', 'from', 'union', 'into', 'ignore', 'replace']);
const CALLABLE = new Set([
    'tinyint', 'smallint', 'mediumint', 'int', 'integer', 'bigint', 'decimal', 'dec', 'numeric', 'fixed',
    'float', 'double', 'real', 'bit', 'char', 'varchar', 'binary', 'varbinary', 'text', 'blob',
    'date', 'datetime', 'timestamp', 'time', 'year', 'enum', 'set',
    'current_timestamp', 'now', 'localtime', 'localtimestamp', 'utc_timestamp', 'curdate', 'current_date',
    'curtime', 'current_time', 'json_valid', 'key', 'index', 'unique', 'check', 'as', 'fulltext', 'spatial'
]);
const COLUMN_TYPES = new Set([
    'tinyint', 'smallint', 'mediumint', 'int', 'integer', 'bigint', 'decimal', 'dec', 'numeric', 'fixed',
    'float', 'double', 'real', 'bit', 'bool', 'boolean', 'char', 'varchar', 'binary', 'varbinary',
    'tinytext', 'text', 'mediumtext', 'longtext', 'tinyblob', 'blob', 'mediumblob', 'longblob',
    'date', 'datetime', 'timestamp', 'time', 'year', 'enum', 'set', 'json', 'uuid', 'inet4', 'inet6'
]);
const NAME_BEFORE_PAREN = new Set(['key', 'index', 'constraint', 'references']);
const VALUE_KINDS = new Set(['ident', 'number', 'string', 'bits']);
const ENGINES = new Set(['innodb']);
const ROW_FORMATS = new Set(['default', 'dynamic', 'fixed', 'compressed', 'redundant', 'compact', 'page']);

function refuse(reason){ return { valid: false, reason }; }

// Skip one comment starting at i and return the index after it, null when no
// comment starts there, or an error object for executable or unterminated forms.
function skipComment(sql, i){
    if(sql[i] === '#' || (sql.startsWith('--', i) && (i + 2 >= sql.length || sql.charCodeAt(i + 2) <= 32))){
        const end = sql.indexOf('\n', i);
        return end === -1 ? sql.length : end + 1;
    }
    if(!sql.startsWith('/*', i)) return null;
    if(sql[i + 2] === '!' || (sql[i + 2] === 'M' && sql[i + 3] === '!'))
        return refuse('DDL contains an executable comment');
    const end = sql.indexOf('*/', i + 2);
    return end === -1 ? refuse('DDL contains an unterminated comment') : end + 2;
}

// Read a quoted string with backslash escapes and doubled quotes, then admit
// only printable content that needs no escape to be written back.
function lexString(sql, i){
    const quote = sql[i];
    let value = '';
    for(let j = i + 1; j < sql.length;){
        const ch = sql[j];
        if(ch === '\\'){
            if(j + 1 >= sql.length) break;
            const esc = sql[j + 1];
            value += Object.prototype.hasOwnProperty.call(ESCAPES, esc) ? ESCAPES[esc] : esc;
            j += 2;
            continue;
        }
        if(ch === quote && sql[j + 1] === quote){ value += quote; j += 2; continue; }
        if(ch === quote){
            if(/[\x00-\x1f\x7f\\]/.test(value)) return refuse('DDL string holds a control character or backslash');
            return { token: { kind: 'string', text: "'" + value.replace(/'/g, "''") + "'" }, next: j + 1 };
        }
        value += ch;
        j++;
    }
    return refuse('DDL contains an unterminated string');
}

// Read a backtick identifier; only names made of letters, digits and
// underscores are accepted, so the rebuilt identifier needs no escaping.
function lexIdent(sql, i){
    const m = /^`([A-Za-z0-9_]{1,64})`/.exec(sql.slice(i, i + 67));
    if(!m) return refuse('DDL identifier is unterminated or has unsupported characters');
    return { token: { kind: 'ident', text: m[0], value: m[1] }, next: i + m[0].length };
}

// Read a bare word, a b'' or x'' literal, a number or a punctuation token.
function lexBare(sql, i, prev){
    const rest = sql.slice(i, i + 256);
    let m = /^([bBxX])'([0-9A-Fa-f]*)'/.exec(rest);
    if(m && (/^[bB]$/.test(m[1]) ? /^[01]*$/.test(m[2]) : true))
        return { token: { kind: 'bits', text: m[0] }, next: i + m[0].length };
    if((m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(rest))){
        if(/^['"`]/.test(rest.slice(m[0].length))) return refuse('DDL uses a string introducer');
        return { token: { kind: 'word', text: m[0], lower: m[0].toLowerCase(), value: m[0] }, next: i + m[0].length };
    }
    const unary = !prev || !(VALUE_KINDS.has(prev.kind) || prev.text === ')');
    if((m = (unary ? /^-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/ : /^\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/).exec(rest))){
        if(/^[A-Za-z0-9_.]/.test(rest.slice(m[0].length))) return refuse('DDL contains a malformed number');
        return { token: { kind: 'number', text: m[0] }, next: i + m[0].length };
    }
    const punct = PUNCT.find(p => rest.startsWith(p));
    if(punct) return { token: { kind: 'punct', text: punct }, next: i + punct.length };
    return refuse('DDL contains an unsupported character');
}

// Tokenize with MariaDB default sql_mode rules, dropping whitespace and comments.
function lexCreateTableDdl(sql){
    const tokens = [];
    for(let i = 0; i < sql.length;){
        if(/[ \t\n\r\f\v]/.test(sql[i])){ i++; continue; }
        const skipped = skipComment(sql, i);
        if(skipped && typeof skipped === 'object') return skipped;
        if(typeof skipped === 'number'){ i = skipped; continue; }
        const ch = sql[i];
        const read = ch === "'" || ch === '"' ? lexString(sql, i) : ch === '`' ? lexIdent(sql, i) : lexBare(sql, i, tokens[tokens.length - 1]);
        if(read.valid === false) return read;
        tokens.push(read.token);
        i = read.next;
    }
    return { tokens };
}

function isWord(token, lower){ return !!token && token.kind === 'word' && token.lower === lower; }
function isPunct(token, text){ return !!token && token.kind === 'punct' && token.text === text; }

// Admit only the generated numeric shadow expression emitted by MariaDB.
function generatedDecimalCastAllowed(item, k){
    return isWord(item[k - 4], 'generated') && isWord(item[k - 3], 'always') &&
        isWord(item[k - 2], 'as') && isPunct(item[k - 1], '(') &&
        isWord(item[k], 'cast') && isPunct(item[k + 1], '(') &&
        item[k + 2] && item[k + 2].kind === 'ident' && isWord(item[k + 3], 'as') &&
        isWord(item[k + 4], 'decimal') && isPunct(item[k + 5], '(') &&
        item[k + 6] && item[k + 6].kind === 'number' && /^\d+$/.test(item[k + 6].text) &&
        isPunct(item[k + 7], ',') && item[k + 8] && item[k + 8].kind === 'number' &&
        /^\d+$/.test(item[k + 8].text) && isPunct(item[k + 9], ')') &&
        isPunct(item[k + 10], ')') && isPunct(item[k + 11], ')') &&
        item[k + 12] && item[k + 12].kind === 'word' &&
        ['virtual', 'stored'].includes(item[k + 12].lower) && k + 13 === item.length;
}

// Admit exactly LOWER/LCASE of one identifier declared by this CREATE TABLE.
// The complete generated-column shape is required so the call cannot appear in
// a default, check, nested expression, or expression with a second argument.
function generatedLowerAllowed(item, k, declaredColumns){
    return isWord(item[k - 4], 'generated') && isWord(item[k - 3], 'always') &&
        isWord(item[k - 2], 'as') && isPunct(item[k - 1], '(') &&
        item[k] && item[k].kind === 'word' && ['lower', 'lcase'].includes(item[k].lower) &&
        isPunct(item[k + 1], '(') && item[k + 2] && item[k + 2].kind === 'ident' &&
        declaredColumns.has(item[k + 2].value) && isPunct(item[k + 3], ')') &&
        isPunct(item[k + 4], ')') && item[k + 5] && item[k + 5].kind === 'word' &&
        ['virtual', 'stored'].includes(item[k + 5].lower) && k + 6 === item.length;
}

// Accept CREATE TABLE [IF NOT EXISTS] <name> ( and nothing else as the head.
function parseHead(tokens, tableName){
    if(!isWord(tokens[0], 'create') || !isWord(tokens[1], 'table')) return refuse('DDL does not start with CREATE TABLE');
    let i = 2;
    const ifNotExists = isWord(tokens[2], 'if') && isWord(tokens[3], 'not') && isWord(tokens[4], 'exists');
    if(ifNotExists) i = 5;
    const name = tokens[i];
    if(!name || (name.kind !== 'ident' && name.kind !== 'word')) return refuse('DDL has no canonical CREATE TABLE name');
    if(name.value !== tableName) return refuse('DDL table name does not match schema key');
    if(isWord(tokens[i + 1], 'like')) return refuse('DDL uses CREATE TABLE LIKE');
    if(!isPunct(tokens[i + 1], '(')) return refuse('DDL has no column list after the table name');
    return { head: tokens.slice(0, i + 2).map(token => token.text).join(' '), next: i + 2 };
}

// Split the column list into top-level items and stop at its closing parenthesis.
function splitBody(tokens, start){
    const items = [];
    let item = [], depth = 0;
    for(let i = start; i < tokens.length; i++){
        const token = tokens[i];
        if(isPunct(token, ';')) return refuse('DDL contains more than one statement');
        if(isPunct(token, '(')) depth++;
        if(isPunct(token, ')') && depth-- === 0){
            if(!item.length) return refuse('DDL has an empty column list item');
            items.push(item);
            return { items, next: i + 1 };
        }
        if(isPunct(token, ',') && depth === 0){
            if(!item.length) return refuse('DDL has an empty column list item');
            items.push(item);
            item = [];
            continue;
        }
        item.push(token);
    }
    return refuse('DDL column list is not closed');
}

// Admit a name directly before an opening parenthesis only as a listed type or
// function, as the name of a key or referenced table, or, inside a key with no
// CHECK, as a column carrying a single prefix length. Quoted and bare names are
// treated alike because MariaDB resolves a backtick name before ( as a call.
function parenAllowed(item, k, prefixAllowed, declaredColumns){
    const name = item[k];
    if(name.kind === 'word' && CALLABLE.has(name.lower)) return true;
    if(generatedDecimalCastAllowed(item, k)) return true;
    if(generatedLowerAllowed(item, k, declaredColumns)) return true;
    if(item[k - 1] && NAME_BEFORE_PAREN.has(item[k - 1].lower)) return true;
    return prefixAllowed && item[k + 2] && item[k + 2].kind === 'number' && /^\d+$/.test(item[k + 2].text) && isPunct(item[k + 3], ')');
}

// Check one column or index definition: no source forms, no unlisted function
// calls and no foreign key into a table outside the replicated set.
function checkItem(item, referenceable, declaredColumns){
    const first = item[0];
    if(isWord(first, 'like')) return refuse('DDL uses LIKE inside the column list');
    if(first.kind !== 'ident' && first.kind !== 'word') return refuse('DDL column list item does not start with a name');
    const isColumn = first.kind === 'ident' || !ITEM_KEYWORDS.has(first.lower);
    if(isColumn && !(item[1] && item[1].kind === 'word' && COLUMN_TYPES.has(item[1].lower)))
        return refuse('DDL column ' + first.text + ' has no known type');
    const prefixAllowed = !isColumn && !item.some(token => isWord(token, 'check'));
    for(let k = 0; k < item.length; k++){
        const token = item[k];
        if(token.kind !== 'word' && token.kind !== 'ident') continue;
        if(isPunct(item[k + 1], '(') && !parenAllowed(item, k, prefixAllowed, declaredColumns))
            return refuse('DDL calls a disallowed function: ' + token.text);
        if(token.kind !== 'word') continue;
        if(BODY_DENY.has(token.lower)) return refuse('DDL uses a disallowed word in the column list: ' + token.text);
        if(token.lower === 'references'){
            const target = item[k + 1];
            if(!target || (target.kind !== 'ident' && target.kind !== 'word') || (referenceable && !referenceable.has(target.value)))
                return refuse('DDL references a table outside the replicated set');
        }
    }
    return { valid: true };
}

// Read one allowlisted table option and return its rebuilt text.
function readOption(tokens, i, seen){
    let t = tokens[i], key = t && t.kind === 'word' ? t.lower : null, j = i + 1;
    if(key === 'default' && tokens[j] && tokens[j].kind === 'word'){ key = tokens[j].lower; j++; if(!['charset', 'character', 'collate'].includes(key)) return null; }
    if(key === 'character'){ if(!isWord(tokens[j], 'set')) return null; key = 'charset'; j++; }
    if(!['engine', 'charset', 'collate', 'auto_increment', 'row_format', 'comment'].includes(key) || seen.has(key)) return null;
    if(isPunct(tokens[j], '=')) j++;
    const v = tokens[j];
    if(!v) return null;
    const ok = key === 'comment' ? v.kind === 'string'
        : key === 'auto_increment' ? v.kind === 'number' && /^\d+$/.test(v.text)
        : v.kind === 'word' && (key === 'engine' ? ENGINES.has(v.lower) : key === 'row_format' ? ROW_FORMATS.has(v.lower) : true);
    if(!ok) return null;
    seen.add(key);
    const label = { engine: 'ENGINE', charset: 'DEFAULT CHARSET', collate: 'COLLATE', auto_increment: 'AUTO_INCREMENT', row_format: 'ROW_FORMAT', comment: 'COMMENT' }[key];
    return { text: label + '=' + v.text, next: j + 1 };
}

// Accept only allowlisted table options after the column list, then an
// optional final delimiter.
function parseOptions(tokens, start){
    const seen = new Set(), options = [];
    for(let i = start; i < tokens.length;){
        if(isPunct(tokens[i], ';')){
            if(i + 1 < tokens.length) return refuse('DDL contains more than one statement');
            break;
        }
        const option = readOption(tokens, i, seen);
        if(!option) return refuse('DDL has a disallowed table option or trailing clause: ' + (tokens[i].text || '').slice(0, 32));
        options.push(option.text);
        i = option.next;
    }
    return { options };
}

// Join accepted tokens with single spaces; a space between any two tokens keeps
// adjacent operators from fusing into a comment opener in the rebuilt text.
function renderItem(item){
    let out = '';
    for(let k = 0; k < item.length; k++){
        const token = item[k], prev = item[k - 1];
        const tight = !prev || token.text === ')' || token.text === ',' || prev.text === '(' ||
            (token.text === '(' && (prev.kind === 'word' || prev.kind === 'ident'));
        out += (tight ? '' : ' ') + token.text;
    }
    return out;
}

// Parse remote CREATE TABLE text and return the rebuilt statement, or a refusal.
// referenceable, when given, is the set of tables a foreign key may name.
function parseCreateTableDdl(sql, tableName, referenceable){
    if(typeof sql !== 'string' || typeof tableName !== 'string') return refuse('DDL is not a string');
    const lexed = lexCreateTableDdl(sql);
    if(lexed.valid === false) return lexed;
    const head = parseHead(lexed.tokens, tableName);
    if(head.valid === false) return head;
    const body = splitBody(lexed.tokens, head.next);
    if(body.valid === false) return body;
    if(!body.items.some(item => item[0].kind === 'ident' || !ITEM_KEYWORDS.has(item[0].lower)))
        return refuse('DDL declares no column');
    const declaredColumns = new Set(body.items.filter(item =>
        item[0].kind === 'ident' || !ITEM_KEYWORDS.has(item[0].lower)).map(item => item[0].value));
    for(const item of body.items){
        const check = checkItem(item, referenceable, declaredColumns);
        if(!check.valid) return check;
    }
    const tail = parseOptions(lexed.tokens, body.next);
    if(tail.valid === false) return tail;
    const columns = body.items.map(item => '  ' + renderItem(item)).join(',\n');
    const sqlOut = head.head + '\n' + columns + '\n)' + (tail.options.length ? ' ' + tail.options.join(' ') : '');
    return { valid: true, sql: sqlOut };
}

module.exports = { parseCreateTableDdl, lexCreateTableDdl };
