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
 * XChain Indexer Sync - Validation Utilities
 *
 * Pure validation functions for identifiers, DDL statements, and
 * WebSocket event schemas. Used across multiple modules to enforce
 * security boundaries on untrusted input.
 *
 ********************************************************************/

const { parseCreateTableDdl } = require('../schema/create_table_ddl');

// Compiled once at module load for performance
const IDENTIFIER_RE = /^[A-Za-z0-9_]+$/;
const DDL_START_RE  = /^\s*CREATE\s+TABLE\s/i;
const DDL_BANNED_STATEMENT_RE = /;\s*(DROP|CREATE\s+TRIGGER|CREATE\s+PROCEDURE|CREATE\s+FUNCTION|CREATE\s+EVENT|CREATE\s+VIEW|EXEC|EXECUTE)\b/i;
const DDL_WRONG_TYPE_RE = /^\s*CREATE\s+(TRIGGER|PROCEDURE|FUNCTION|EVENT|VIEW)\b/i;

const VALID_WS_TYPES = new Set(['block', 'reorg', 'status']);
const COLUMN_TYPES = new Set([
    'tinyint', 'smallint', 'mediumint', 'int', 'integer', 'bigint',
    'decimal', 'numeric', 'float', 'double', 'real', 'bit', 'boolean',
    'char', 'varchar', 'binary', 'varbinary',
    'tinytext', 'text', 'mediumtext', 'longtext',
    'tinyblob', 'blob', 'mediumblob', 'longblob',
    'date', 'datetime', 'timestamp', 'time', 'year', 'enum', 'set', 'json'
]);

// SQL identifiers (table, column, database) are restricted to [A-Za-z0-9_] and
// 1 to 64 characters, which is what makes them safe to splice into DDL.
// Validate a SQL identifier (table name, column name, database name).
// Accepts only [A-Za-z0-9_], 1–64 characters.
function validateIdentifier(val){
    if(val === null || val === undefined)
        return { valid: false, reason: 'Identifier is null or undefined' };
    if(typeof val !== 'string')
        return { valid: false, reason: 'Identifier is not a string' };
    if(val.length === 0)
        return { valid: false, reason: 'Identifier is empty' };
    if(val.length > 64)
        return { valid: false, reason: 'Identifier exceeds 64 characters' };
    if(!IDENTIFIER_RE.test(val))
        return { valid: false, reason: 'Identifier contains invalid characters' };
    return { valid: true };
}

// Validate a DDL statement from a remote source.
// Must start with CREATE TABLE; rejects dangerous statement types and
// multi-statement injection (DROP, TRIGGER, PROCEDURE, etc. after semicolons).
function validateDdl(sql){
    if(sql === null || sql === undefined)
        return { valid: false, reason: 'DDL is null or undefined' };
    if(typeof sql !== 'string')
        return { valid: false, reason: 'DDL is not a string' };
    if(sql.trim().length === 0)
        return { valid: false, reason: 'DDL is empty' };
    if(!DDL_START_RE.test(sql))
        return { valid: false, reason: 'DDL does not start with CREATE TABLE' };
    if(DDL_WRONG_TYPE_RE.test(sql))
        return { valid: false, reason: 'DDL is a disallowed statement type' };
    if(DDL_BANNED_STATEMENT_RE.test(sql))
        return { valid: false, reason: 'DDL contains disallowed statement after semicolon' };
    return { valid: true };
}

// Bind remote CREATE text to the table name carried beside it, then run it
// through the lexing CREATE TABLE grammar, which refuses source forms, trailing
// statements and any table option outside its allowlist.
function validateCreateTableDdl(sql, tableName){
    const basic = validateDdl(sql);
    if(!basic.valid) return basic;
    const name = /^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:`([A-Za-z0-9_]+)`|([A-Za-z0-9_]+))\s*\(/i.exec(sql);
    if(!name) return { valid: false, reason: 'DDL has no canonical CREATE TABLE name' };
    if((name[1] || name[2]) !== tableName)
        return { valid: false, reason: 'DDL table name does not match schema key' };
    const parsed = parseCreateTableDdl(sql, tableName);
    return parsed.valid ? { valid: true } : parsed;
}

// Extract the ordered list of column names from a CREATE TABLE DDL
// (as produced by SHOW CREATE TABLE). Column definition lines are the
// only lines that start with a backtick-quoted identifier; the opening
// `CREATE TABLE \`name\` (` line begins with CREATE, and constraint lines
// begin with PRIMARY/UNIQUE/KEY/CONSTRAINT/FULLTEXT etc. Returns [] for
// non-string input or a DDL with no parseable columns.
function extractColumnNames(ddl){
    if(typeof ddl !== 'string') return [];
    let names = [];
    for(let line of ddl.split('\n')){
        let trimmed = line.trim();
        if(trimmed.charAt(0) !== '`') continue;
        let endTick = trimmed.indexOf('`', 1);
        if(endTick <= 1) continue;
        names.push(trimmed.substring(1, endTick));
    }
    return names;
}

// Tokenize into a deliberately closed alphabet before interpreting remote DDL.
// Reject any byte that has no role in the supported column grammar.
function tokenizeColumnDefinition(def){
    let tokens = [];
    for(let i = 0; i < def.length;){
        // Ignore whitespace because the renderer supplies canonical spacing.
        if(/\s/.test(def[i])){ i++; continue; }
        let rest = def.slice(i), match = null;
        // Recognize backtick names only when every identifier byte is harmless.
        if(rest[0] === '`') match = /^`([A-Za-z0-9_]+)`/.exec(rest);
        // Keep string literals whole, permitting doubled quotes but no escapes.
        else if(rest[0] === "'") match = /^'(?:[^'\\\r\n\0]|'')*'/.exec(rest);
        // Recognize bare words for types, attributes and unquoted identifiers.
        else if(/[A-Za-z_]/.test(rest[0])) match = /^[A-Za-z_][A-Za-z0-9_]*/.exec(rest);
        // Recognize plain decimals without exponent or expression syntax.
        else if(rest[0] === '-' || /[0-9]/.test(rest[0])) match = /^-?\d+(?:\.\d+)?/.exec(rest);
        // Admit only grammar punctuation: parentheses and commas.
        else if(rest[0] === '(' || rest[0] === ')' || rest[0] === ',') match = [rest[0]];
        // Refuse comments, delimiters, operators, double quotes and backslashes.
        if(!match) return null;
        let text = match[0];
        tokens.push({ text, lower: text.toLowerCase() });
        i += text.length;
    }
    return tokens;
}

// Consume numeric type sizes or quoted ENUM and SET members as nonempty lists.
// Refuse negative sizes, mixed argument classes and unbalanced parentheses.
function consumeTypeArguments(tokens, state, type){
    if(!tokens[state.i] || tokens[state.i].text !== '(') return true;
    state.i++;
    let expect = type === 'enum' || type === 'set' ? "'" : 'number';
    let count = 0;
    while(state.i < tokens.length){
        let token = tokens[state.i];
        if(token.text === ')' && count > 0){ state.i++; return true; }
        if(count > 0){ if(token.text !== ',') return false; state.i++; token = tokens[state.i]; }
        if(!token) return false;
        if(expect === "'" ? token.text[0] !== "'" : !/^-?\d+(?:\.\d+)?$/.test(token.text)) return false;
        if(expect === 'number' && token.text[0] === '-') return false;
        state.i++; count++;
    }
    return false;
}

// Consume CURRENT_TIMESTAMP with optional integer precision only.
// Refuse function arguments that could turn a default into an expression.
function consumeCurrentTimestamp(tokens, state){
    let token = tokens[state.i];
    if(!token || token.lower !== 'current_timestamp') return false;
    state.i++;
    if(tokens[state.i] && tokens[state.i].text === '('){
        state.i++;
        if(tokens[state.i] && /^\d+$/.test(tokens[state.i].text)) state.i++;
        if(!tokens[state.i] || tokens[state.i].text !== ')') return false;
        state.i++;
    }
    return true;
}

// Limit defaults to NULL, one literal number, one string or CURRENT_TIMESTAMP.
// Exclude functions, operators and references to other columns.
function consumeDefault(tokens, state){
    let token = tokens[state.i];
    if(!token) return false;
    if(token.lower === 'null' || token.text[0] === "'" || /^-?\d+(?:\.\d+)?$/.test(token.text)){
        state.i++;
        return true;
    }
    return consumeCurrentTimestamp(tokens, state);
}

// Consume only the finite attribute allowlist and reject repeated attributes.
// Treat NULL and NOT NULL as one choice so contradictory forms cannot survive.
function consumeColumnAttributes(tokens, state){
    let seen = new Set();
    while(state.i < tokens.length){
        let key = tokens[state.i].lower;
        if(seen.has(key)) return false;
        if(key === 'unsigned' || key === 'zerofill' || key === 'auto_increment'){ state.i++; seen.add(key); continue; }
        if(key === 'null'){ state.i++; seen.add('nullable'); continue; }
        if(key === 'not' && tokens[state.i + 1] && tokens[state.i + 1].lower === 'null'){
            if(seen.has('nullable')) return false;
            state.i += 2; seen.add('nullable'); continue;
        }
        if(key === 'character' && tokens[state.i + 1] && tokens[state.i + 1].lower === 'set' && tokens[state.i + 2]){
            state.i += 3; seen.add(key); continue;
        }
        if(key === 'collate' && tokens[state.i + 1]){ state.i += 2; seen.add(key); continue; }
        if(key === 'default'){ state.i++; if(!consumeDefault(tokens, state)) return false; seen.add(key); continue; }
        if(key === 'comment' && tokens[state.i + 1] && tokens[state.i + 1].text[0] === "'"){
            state.i += 2; seen.add(key); continue;
        }
        if(key === 'on' && tokens[state.i + 1] && tokens[state.i + 1].lower === 'update'){
            state.i += 2; if(!consumeCurrentTimestamp(tokens, state)) return false; seen.add(key); continue;
        }
        if(key === 'generated' && consumeGeneratedColumn(tokens, state)){
            seen.add(key); continue;
        }
        return false;
    }
    return true;
}

// Limit generated columns to one copied identifier or one decimal cast and a storage mode.
// Refuse other expressions, nested calls and trailing generated-column clauses.
function consumeGeneratedColumn(tokens, state){
    const start = state.i;
    if(!tokens[start + 1] || tokens[start + 1].lower !== 'always' ||
       !tokens[start + 2] || tokens[start + 2].lower !== 'as' ||
       !tokens[start + 3] || tokens[start + 3].text !== '(') return false;
    let storage = start + 6;
    const copied = tokens[start + 4] && /^`?[A-Za-z0-9_]+`?$/.test(tokens[start + 4].text) &&
        tokens[start + 5] && tokens[start + 5].text === ')';
    const decimalCast = tokens[start + 4] && tokens[start + 4].lower === 'cast' &&
        tokens[start + 5] && tokens[start + 5].text === '(' &&
        tokens[start + 6] && /^`[A-Za-z0-9_]+`$/.test(tokens[start + 6].text) &&
        tokens[start + 7] && tokens[start + 7].lower === 'as' &&
        tokens[start + 8] && tokens[start + 8].lower === 'decimal' &&
        tokens[start + 9] && tokens[start + 9].text === '(' &&
        tokens[start + 10] && /^\d+$/.test(tokens[start + 10].text) &&
        tokens[start + 11] && tokens[start + 11].text === ',' &&
        tokens[start + 12] && /^\d+$/.test(tokens[start + 12].text) &&
        tokens[start + 13] && tokens[start + 13].text === ')' &&
        tokens[start + 14] && tokens[start + 14].text === ')' &&
        tokens[start + 15] && tokens[start + 15].text === ')';
    if(decimalCast) storage = start + 16;
    else if(!copied) return false;
    if(!tokens[storage] || !['virtual', 'stored'].includes(tokens[storage].lower)) return false;
    state.i = storage + 1;
    return true;
}

// Rebuild from accepted tokens so no unchecked source text reaches ALTER TABLE.
// Normalize spacing while preserving literal spelling and argument order.
function renderColumnTokens(tokens){
    let out = '';
    for(let i = 0; i < tokens.length; i++){
        let token = tokens[i];
        if(token.text === '(') out += tokens[i - 1] && tokens[i - 1].lower === 'as' ? ' (' : '(';
        else if(token.text === ',' || token.text === ')') out += token.text;
        else out += (out && !out.endsWith('(') && !out.endsWith(',') ? ' ' : '') + token.text;
    }
    return out;
}

// Parse one quoted name, one known type and only allowed attributes.
// Require full consumption so extra ALTER actions cannot trail the column.
function parseColumnDefinition(def, columnName){
    let tokens = tokenizeColumnDefinition(def);
    if(!tokens || tokens.length < 2 || tokens[0].text !== '`' + columnName + '`') return null;
    let type = tokens[1].lower;
    if(!COLUMN_TYPES.has(type)) return null;
    let state = { i: 2 };
    if(!consumeTypeArguments(tokens, state, type)) return null;
    if(!consumeColumnAttributes(tokens, state) || state.i !== tokens.length) return null;
    return renderColumnTokens(tokens);
}

// Parse and rebuild a remote column definition before it reaches ALTER TABLE.
// Refuse quoted-parenthesis tricks, SQL comments, delimiters and extra actions.
function extractColumnDefinition(ddl, columnName){
    if(typeof ddl !== 'string' || typeof columnName !== 'string') return null;
    for(let line of ddl.split('\n')){
        let trimmed = line.trim();
        if(!trimmed.startsWith('`' + columnName + '`')) continue;
        return parseColumnDefinition(trimmed.replace(/,\s*$/, ''), columnName);
    }
    return null;
}

// Blank out quoted regions ('...', `...`, "...") so a keyword scan cannot be
// fooled by attacker or comment text inside a column definition. Doubled quotes
// are MariaDB's escape form and stay inside the region. Length is preserved so
// callers can still index into the original string.
function maskSqlQuoted(sql){
    let out   = '';
    let quote = null;
    for(let i = 0; i < sql.length; i++){
        let ch = sql.charAt(i);
        if(quote){
            if(ch === quote && sql.charAt(i + 1) === quote){ out += '  '; i++; continue; }
            if(ch === quote){ quote = null; out += ' '; continue; }
            out += ' ';
            continue;
        }
        if(ch === "'" || ch === '`' || ch === '"'){ quote = ch; out += ' '; continue; }
        out += ch;
    }
    return out;
}

// True when a column definition line declares AUTO_INCREMENT. Quote-aware: a
// COMMENT 'auto_increment' must not read as one, because the caller uses this
// to decide whether the generated ALTER needs a key clause and a false positive
// would bolt a spurious index onto an ordinary column.
function isAutoIncrementDefinition(def){
    if(typeof def !== 'string') return false;
    return /\bAUTO_INCREMENT\b/i.test(maskSqlQuoted(def));
}

function isRequiredColumnWithoutDefault(def){
    const tokens = (tokenizeColumnDefinition(def) || []).slice(2), args = ['collate', 'set', 'charset'];
    const has = word => tokens.some((token, k) => token.lower === word && !(k > 0 && args.includes(tokens[k - 1].lower)));
    return has('not') && has('null') && !has('default') && !has('auto_increment') && !has('generated');
}

// Find the source-side index that covers a single column, as declared in a
// CREATE TABLE DDL (SHOW CREATE TABLE output). Returns
// { type: 'primary'|'unique'|'index', name, columns } for the narrowest
// single-column key on that column, or null when the source declares none.
//
// Exists for the AUTO_INCREMENT case: MariaDB refuses an ALTER that adds an
// auto-increment column without making it a key (errno 1075), so the generated
// ALTER has to carry the source's own key rather than invent one. Multi-column
// keys are ignored: they are not reproducible from a single ADD COLUMN and the
// caller synthesises a UNIQUE key instead. Preference order primary > unique >
// index keeps the replica's key as close to the source as the statement allows.
function extractKeyForColumn(ddl, columnName){
    if(typeof ddl !== 'string' || typeof columnName !== 'string') return null;
    let best = null;
    const RANK = { primary: 0, unique: 1, index: 2 };
    for(let line of ddl.split('\n')){
        let trimmed = line.trim().replace(/,\s*$/, '');
        if(trimmed.indexOf(';') !== -1) continue;

        let type = null, name = null, colsRaw = null, m = null;
        // Greedy inner capture: an index part may carry a prefix length
        // (`pubkey`(16)), so the closing paren is the LAST one on the line.
        if((m = /^PRIMARY\s+KEY\s*\((.*)\)$/i.exec(trimmed))){
            type = 'primary'; colsRaw = m[1];
        } else if((m = /^UNIQUE\s+KEY\s+`([^`]+)`\s*\((.*)\)$/i.exec(trimmed))){
            type = 'unique'; name = m[1]; colsRaw = m[2];
        } else if((m = /^KEY\s+`([^`]+)`\s*\((.*)\)$/i.exec(trimmed))){
            type = 'index'; name = m[1]; colsRaw = m[2];
        } else {
            continue;
        }

        // Index parts are `col` or `col`(n) (prefix length); anything that is not
        // a plain backtick-quoted identifier (a functional/expression index) makes
        // the whole key unusable here.
        let parts = colsRaw.split(',').map(p => p.trim());
        let cols  = [];
        let clean = true;
        for(let part of parts){
            let pm = /^`([^`]+)`(\(\d+\))?$/.exec(part);
            if(!pm || !validateIdentifier(pm[1]).valid){ clean = false; break; }
            cols.push(pm[1]);
        }
        if(!clean || cols.length !== 1 || cols[0] !== columnName) continue;
        if(name !== null && !validateIdentifier(name).valid) continue;

        let candidate = { type, name: name, columns: cols };
        if(best === null || RANK[type] < RANK[best.type]) best = candidate;
    }
    return best;
}

// Validate a WebSocket event has the expected shape.
// Accepted types: block, reorg, status.
// block/reorg require a positive integer block_index.
// status requires a non-negative block_height (or null).
function validateWsEvent(event){
    if(event === null || event === undefined)
        return { valid: false, reason: 'Event is null or undefined' };
    if(typeof event !== 'object' || Array.isArray(event))
        return { valid: false, reason: 'Event is not an object' };
    if(typeof event.type !== 'string')
        return { valid: false, reason: 'Event type is not a string' };
    if(!VALID_WS_TYPES.has(event.type))
        return { valid: false, reason: 'Unknown event type: ' + event.type };

    if(event.type === 'block' || event.type === 'reorg'){
        if(event.block_index === null || event.block_index === undefined)
            return { valid: false, reason: event.type + ' event missing block_index' };
        if(typeof event.block_index !== 'number' || !Number.isFinite(event.block_index))
            return { valid: false, reason: event.type + ' event block_index is not a finite number' };
        if(!Number.isInteger(event.block_index))
            return { valid: false, reason: event.type + ' event block_index is not an integer' };
        if(event.block_index < 0)
            return { valid: false, reason: event.type + ' event block_index is negative' };
    }

    if(event.type === 'status'){
        if(event.block_height !== null && event.block_height !== undefined){
            if(typeof event.block_height !== 'number' || !Number.isFinite(event.block_height))
                return { valid: false, reason: 'status event block_height is not a finite number' };
        }
    }

    return { valid: true, type: event.type };
}

module.exports = {
    validateIdentifier,
    validateDdl,
    validateCreateTableDdl,
    validateWsEvent,
    extractColumnNames,
    extractColumnDefinition,
    isAutoIncrementDefinition, isRequiredColumnWithoutDefault,
    extractKeyForColumn
};
