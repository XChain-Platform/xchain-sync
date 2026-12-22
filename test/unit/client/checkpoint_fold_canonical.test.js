/*********************************************************************
 *
 * Copyright © 2025–2026 Dankest, LLC
 * Based on XChain Platform by Dankest, LLC – https://dankest.llc
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This file is part of XChain Platform. Licensed under the GNU Affero
 * General Public License v3.0 or later; see LICENSE.md.
 *
 **********************************************************************
 * Standalone byte vector for the ANCHOR v3 fold-wrapper branch of the vendored
 * canonicalCheckpoint. The twin loop in ../checkpoint_twin.test.js skips without the
 * SDK checkout and passes on an edit made to both copies, so this must hold alone.
 ********************************************************************/

const assert = require('assert');
const crypto = require('crypto');
const checkpoint = require('../../../src/checkpoint');

describe('vendored checkpoint verifier fold-wrapper canonical @regression', function(){
    it('pins the archive row root suffix and distinct root-form round id', function(){
        const base = { chain: 'BTC', network: 'regtest', block_index: 100,
            block_hash: 'c0'.repeat(32), ledger_hash: 'a1'.repeat(32),
            actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
            checkpoint_seq: 7, snapshot_block: 100,
            state_root: 'd4'.repeat(32), state_root_version: 1,
            block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1 };
        const fold = { match_batch_seq: 42, row_count: 8, match_count: 2,
            row_root: 'D4C7EFE805D2510EC8A60819CC3FB70FD0EEE3F5232901B5C0CF9CCF34C78CDC' };
        const raw = ['XCHECKPOINT', 'BTC', 'regtest', '100', 'c0'.repeat(32), 'a1'.repeat(32),
            'b2'.repeat(32), 'c3'.repeat(32), '7', '100', 'd4'.repeat(32), '1', 'e5'.repeat(32), '1'].join('|');
        assert.strictEqual(checkpoint.canonicalCheckpoint(Object.assign({}, base, { fold_archive: fold })),
            'EQUIV|XCHECKPOINT|BTC|regtest|100|7|42|R|0||' + raw
            + '|XCAROOT1|42|8|2|d4c7efe805d2510ec8a60819cc3fb70fd0eee3f5232901b5c0cf9ccf34c78cdc');
    });

    // Pin the fold-wrapper bytes on regtest, where CHECKPOINT_COMMITMENT and EQUIV arm at genesis:
    // the batch fields follow the roots, the CRC is lowercased and the round id gains the seq.
    // The expected string is written from the spec parts, the same literal as the SDK's vector.
    it('canonicalCheckpoint matches the ANCHOR v3 fold-wrapper spec byte-for-byte (archive suffix, round-id seq)', function(){
        const base = { chain: 'BTC', network: 'regtest', block_index: 100,
            block_hash: 'c0'.repeat(32), ledger_hash: 'a1'.repeat(32),
            actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
            checkpoint_seq: 7, snapshot_block: 100,
            state_root: 'd4'.repeat(32), state_root_version: 1,
            block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1 };
        const fold = { match_batch_seq: 42, match_count: 17, batch_crc32: '9C4E1B22', total_chunks: 1 };
        const plainRaw = ['XCHECKPOINT', 'BTC', 'regtest', '100', 'c0'.repeat(32), 'a1'.repeat(32), 'b2'.repeat(32),
            'c3'.repeat(32), '7', '100', 'd4'.repeat(32), '1', 'e5'.repeat(32), '1'].join('|');
        assert.strictEqual(
            checkpoint.canonicalCheckpoint(Object.assign({}, base, { fold_archive: fold })),
            'EQUIV|XCHECKPOINT|BTC|regtest|100|7|42|0||' + plainRaw + '|42|17|9c4e1b22|1',
            'sync fold-wrapper canonical drifted from the hub foldArchiveCanonical and the SDK copy; re-align the vendored twin');
        assert.strictEqual(
            checkpoint.canonicalCheckpoint(Object.assign({}, base, { fold_archive: null })),
            'EQUIV|XCHECKPOINT|BTC|regtest|100|7|0||' + plainRaw,
            'a null fold_archive must add neither the archive suffix nor the round-id seq');
    });
});

describe('fold-wrapper body digest signatures @regression', function(){
    const bodyDigest = crypto.createHash('sha256').update('{"matches":[]}').digest('hex');
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
    const pubkey = publicKey.export({ format: 'der', type: 'spki' }).subarray(-32).toString('hex');
    const validators = [{ pubkey, source: pubkey, weight: '100' }];

    function fixture(network, digest){
        const cp = { chain: 'BTC', network, block_index: 100,
            block_hash: 'c0'.repeat(32), ledger_hash: 'a1'.repeat(32),
            actions_hash: 'b2'.repeat(32), contract_hash: 'c3'.repeat(32),
            checkpoint_seq: 7, snapshot_block: 100,
            state_root: 'd4'.repeat(32), state_root_version: 1,
            block_merkle_root: 'e5'.repeat(32), block_merkle_version: 1,
            fold_archive: { match_batch_seq: 42, match_count: 17, batch_crc32: '9C4E1B22', total_chunks: 1 } };
        let canonical = ['XCHECKPOINT', 'BTC', network, '100', 'c0'.repeat(32), 'a1'.repeat(32),
            'b2'.repeat(32), 'c3'.repeat(32), '7', '100'].join('|');
        if(network === 'regtest'){
            canonical += '|' + ['d4'.repeat(32), '1', 'e5'.repeat(32), '1'].join('|');
            canonical = 'EQUIV|XCHECKPOINT|BTC|regtest|100|7|42|0||' + canonical;
        }
        canonical += '|42|17|9c4e1b22|1';
        if(digest != null){
            cp.fold_archive.body_sha256 = digest;
            canonical += '|' + digest;
        }
        cp.validator_signatures = [{ pubkey,
            sig: crypto.sign(null, Buffer.from(canonical, 'utf8'), privateKey).toString('hex') }];
        return { cp, canonical };
    }

    for(const network of ['mainnet', 'regtest']){
        it(network + ': preserves and verifies the legacy four-field archive suffix', function(){
            const { cp, canonical } = fixture(network);
            assert.strictEqual(checkpoint.canonicalCheckpoint(cp), canonical);
            assert.strictEqual(checkpoint.verifyCheckpoint(cp, validators).valid, true);
            cp.fold_archive.body_sha256 = null;
            assert.strictEqual(checkpoint.canonicalCheckpoint(cp), canonical);
            assert.strictEqual(checkpoint.verifyCheckpoint(cp, validators).valid, true);
        });

        it(network + ': appends the fifth canonical segment when the body digest is present', function(){
            const { cp, canonical } = fixture(network, bodyDigest);
            assert.strictEqual(checkpoint.canonicalCheckpoint(cp), canonical);
        });

        it(network + ': verifies an independently signed digest-bearing wrapper after JSON parsing', function(){
            const { cp } = fixture(network, bodyDigest);
            const parsed = JSON.parse(JSON.stringify(cp));
            parsed.validator_signatures = JSON.stringify(parsed.validator_signatures);
            const result = checkpoint.verifyCheckpoint(parsed, validators);
            assert.strictEqual(result.valid, true);
            assert.strictEqual(result.validSigs, 1);
        });

        it(network + ': rejects a changed or removed digest on a signed wrapper', function(){
            const { cp } = fixture(network, bodyDigest);
            cp.fold_archive.body_sha256 = 'ff'.repeat(32);
            let result = checkpoint.verifyCheckpoint(cp, validators);
            assert.strictEqual(result.valid, false);
            assert.strictEqual(result.validSigs, 0);
            delete cp.fold_archive.body_sha256;
            result = checkpoint.verifyCheckpoint(cp, validators);
            assert.strictEqual(result.valid, false);
            assert.strictEqual(result.validSigs, 0);
        });

        it(network + ': rejects an unsigned digest injected into a legacy-signed wrapper', function(){
            const { cp } = fixture(network);
            cp.fold_archive.body_sha256 = bodyDigest;
            const result = checkpoint.verifyCheckpoint(cp, validators);
            assert.strictEqual(result.valid, false);
            assert.strictEqual(result.validSigs, 0);
        });
    }
});
