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
 * Generated column validation for replica schema evolution.
 *
 ********************************************************************/

// Match the copied identifier form accepted by existing replica schemas.
function copiedColumnAllowed(tokens, start){
    return tokens[start + 4] && /^`?[A-Za-z0-9_]+`?$/.test(tokens[start + 4].text) &&
        tokens[start + 5] && tokens[start + 5].text === ')';
}

// Match the numeric shadow expression emitted for generated balance columns.
function decimalCastAllowed(tokens, start){
    return tokens[start + 4] && tokens[start + 4].lower === 'cast' &&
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
}

// Limit generated columns to one copied identifier or one decimal cast and a storage mode.
// Refuse other expressions, nested calls and trailing generated-column clauses.
function consumeGeneratedColumn(tokens, state){
    const start = state.i;
    if(!tokens[start + 1] || tokens[start + 1].lower !== 'always' ||
       !tokens[start + 2] || tokens[start + 2].lower !== 'as' ||
       !tokens[start + 3] || tokens[start + 3].text !== '(') return false;
    let storage = start + 6;
    if(decimalCastAllowed(tokens, start)) storage = start + 16;
    else if(!copiedColumnAllowed(tokens, start)) return false;
    if(!tokens[storage] || !['virtual', 'stored'].includes(tokens[storage].lower)) return false;
    state.i = storage + 1;
    return true;
}

module.exports = { consumeGeneratedColumn };
