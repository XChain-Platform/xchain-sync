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
 *********************************************************************/

'use strict';

module.exports = {
    indexer: {
        through: '2026-12-26',
        before: [
            '2026-05-30-balances-composite-index.sql',
            '2026-06-03-unique-full-column-index-addresses.sql',
            '2026-06-13-attests-request-status-add-rejected.sql',
            '2026-06-17-attests-drop-unique-request-id-version.sql',
            '2026-06-19-index-tables-add-block-index.sql',
            '2026-06-21-index-tables-block-index-secondary-idx.sql',
            '2026-06-23-tokens-action-index-idx.sql',
            '2026-06-23-validator-rewards-block-index-idx.sql',
            '2026-06-26-cross-chain-settlements-block-index-idx.sql',
            '2026-06-26-unstakes-cooldown-status-composite-idx.sql',
            '2026-06-27-polls-weight-mode-add-quadratic-time-weighted.sql',
            '2026-07-03-votes-append-only-unique-idx.sql',
            '2026-07-05-contract-index-columns-nullable.sql',
            '2026-07-05-polls-binding-callback-columns.sql',
            '2026-07-07-tick-id-columns-nullable.sql',
            '2026-07-10-contract-state-bin-key-index.sql',
            '2026-07-13-balances-drop-redundant-address-id-index.sql',
            '2026-07-15-markets-dedup-unique-pair.sql',
            '2026-07-15-sweeps-drop-legacy-escrows-column.sql',
            '2026-07-16-reposition-state-key-bin.sql',
            '2026-07-17-attests-add-responsible-set-json.sql',
            '2026-07-17-polls-callback-delay-columns.sql',
            '2026-07-18-reward-tables-source-block-composite-idx.sql',
            '2026-07-18-status-tables-status-action-composite-idx.sql',
            '2026-07-19-anchor-actions-publisher-attestation-columns.sql',
            '2026-07-19-events-reorg-marker-witness-columns.sql',
            '2026-07-24-pubkeys-widen-uncompressed.sql',
            '2026-07-26-bet-cancel-resolve-status-tables.sql',
            '2026-07-28-escrow-leaf-journal-table.sql',
            '2026-07-29-gated-files-threshold-and-publisher.sql',
            '2026-07-30-attests-add-relay-origin-columns.sql',
            '2026-08-10-bet-cancel-resolve-standalone-indexes.sql',
            '2026-08-11-attests-relay-identity-index.sql',
            '2026-08-12-validator-rewards-derive-block-index.sql',
            '2026-08-13-contract-delegation-rotations-table.sql',
            '2026-08-15-destroys-drop-unique-action-index.sql',
            '2026-08-15-lists-add-memo.sql',
            '2026-08-19-attest-validator-stats-surrogate-id.sql',
            '2026-08-19-files-name-index.sql',
            '2026-08-19-utf8mb4-index-memos-memo.sql',
            '2026-08-19-utf8mb4-user-text-columns.sql',
            '2026-08-24-validator-rewards-round-qualifier.sql',
            '2026-08-26-prices-add-v2-batch-columns.sql',
            '2026-08-28-anchor-actions-section-index-pk.sql',
            '2026-08-30-rollcall-tables.sql',
            '2026-09-02-utf8mb4-raw-wire-fields-not-null.sql',
            '2026-09-02-utf8mb4-raw-wire-fields.sql',
            '2026-09-03-attests-batch-action-index.sql',
            '2026-09-03-attests-batch-chunk-columns.sql',
            '2026-09-07-rollcall-gates.sql',
            '2026-09-08-deploy-deferred-assembly.sql',
            '2026-09-10-markets-native-coin-side.sql',
            '2026-09-11-contract-meta-columns.sql',
            '2026-09-12-bridge-tables.sql',
            '2026-09-13-destroys-sends-leg-ordinal.sql',
            '2026-09-30-list-share-tables.sql',
            '2026-10-01-list-metas.sql',
            '2026-10-01-list-transfers.sql',
            '2026-10-06-resolved-block-idx.sql',
            '2026-10-07-ledger-covering-index.sql',
            '2026-10-08-token-bridge-fields.sql',
            '2026-10-09-bet-edits.sql',
            '2026-10-14-anchor-block-doge-and-checkpoint-block-idx.sql',
            '2026-10-17-dispenser-statuses-dispenser-action-idx.sql',
            '2026-10-17-dispensers-sweeps-column-order.sql',
            '2026-10-17-ledger-address-tick-amount-index.sql',
            '2026-10-18-anchor-actions-pre-archive-status.sql',
            '2026-10-19-bridge-escrow-anchor-axis-checkpoint-idx.sql',
            '2026-10-21-rollcall-actions.sql',
            '2026-10-23-index-tickers-full-tick-prefix.sql',
            '2026-11-01-index-memos-binary-collation.sql',
            '2026-11-15-file-multipart-tables.sql',
            '2026-11-16-mappings-actions-address-history-idx.sql',
            '2026-11-16-price-snapshots-pair-status-ts-index.sql',
            '2026-11-17-file-multipart-uncapped.sql',
            '2026-11-19-pending-hub-pushes-widen-payload.sql',
            '2026-11-19-vote-watermark-action-index-idx.sql',
            '2026-12-01-state-tree-nodes-drop-child-indexes.sql',
            '2026-12-03-attest-mirror-lap-position.sql',
            '2026-12-03-deploy-chunk-bounded-read-index.sql',
            '2026-12-05-contract-delegation-slot-composite-idx.sql',
            '2026-12-05-explorer-read-indexes.sql',
            '2026-12-05-stats-read-model-tables.sql',
            '2026-12-06-anchor-actions-body-sha256.sql',
            '2026-12-06-balances-numeric-amount-index.sql',
            '2026-12-06-validator-detail-token-send-indexes.sql',
            '2026-12-19-anchor-actions-row-root.sql',
            '2026-12-19-anchor-root-row-mirror.sql',
            '2026-12-23-anchor-actions-supersession-marker.sql',
            '2026-12-23-coinpay-statuses-composite-idx.sql'
        ],
        accounted: [
            '2026-12-26-index-tickers-lower-index.sql',
            '2026-12-26-ledger-address-action-index.sql',
            '2026-12-26-list-items-action-item-index.sql',
            '2026-12-26-orders-match-book-index.sql',
            '2026-12-26-swap-match-book-indexes.sql'
        ],
        hashes: {
            '2026-12-26-index-tickers-lower-index.sql':
                '1d19e8cfaf69e4054b5f853a52a7e4a5c78c92d45021ec26c35a8d4f5045f4c5',
            '2026-12-26-ledger-address-action-index.sql':
                'c2b310e4ce7930ee9bf3bb4f0ff8491bae9376c2a25471154db8e6245541c2b8',
            '2026-12-26-list-items-action-item-index.sql':
                '6766afffaf88e7a4b577b77b8ebee0d317e859a0f602da2cecfa326072fa0967',
            '2026-12-26-orders-match-book-index.sql':
                'd514aae60389756973157a1bd5846a4036e14b8c0f1bc331ad23aff67e5c26ac',
            '2026-12-26-swap-match-book-indexes.sql':
                '10fe4b017280846fc9343b4566613bf8348a6fce1f9285595ab4ac420a42d0aa'
        },
        historicalHashes: {
            '2026-12-23-anchor-actions-supersession-marker.sql':
                '24476ee1daa4f37f15ba34a574155c6bd913e4ae3608bc79d3eb7289b1f65665',
            '2026-12-23-coinpay-statuses-composite-idx.sql':
                '23a640812de09064424e38975f1dbad347580df027a0bbb86af4bc43621a9d64',
            '2026-12-19-anchor-actions-row-root.sql':
                '4ba47365dd94fd97c4f47da8f1098af102d7a4f577243acd07ab835d5fde9a03',
            '2026-12-19-anchor-root-row-mirror.sql':
                '347d0975710a0c3ec340b57ae2278bf420edc5fbdd81297d25be50e0de0af415',
            '2026-12-06-anchor-actions-body-sha256.sql':
                'ac0d90f2ebd7c04da850eac999860018a41dfb4e5c9bdf67f77aeede31b5294f',
            '2026-12-06-balances-numeric-amount-index.sql':
                'bb362657f7ac6b0b0d6d2aea61a2fc58fe2fe2938d03cbe73f44b48ae787c772',
            '2026-12-06-validator-detail-token-send-indexes.sql':
                '76cae74d21987cd7c43ec72149de8838ac5e5864657c3de4e232adcac5b93451',
            '2026-12-05-explorer-read-indexes.sql':
                '84412981ba042f4b03f39136d0bc7cd3ea28a48381859e07d93feccf964f8098',
            '2026-12-05-stats-read-model-tables.sql':
                '95bb0afaff66e00e04d759d48d561bf0622ff305ce73e0add0eabde4b59f1439'
        },
        // Index-only: explorer read indexes and the validator/detail/send indexes are
        // non-unique secondary indexes on replicated tables. The balances migration also
        // adds a generated projection, so it is accounted as schema DDL while sync
        // excludes that database-generated value from inserts.
        indexOnly: [
            '2026-12-05-explorer-read-indexes.sql',
            '2026-12-06-validator-detail-token-send-indexes.sql'
        ]
    },
    decoder: {
        through: '2026-08-22',
        before: [
            '2026-05-28-unique-index-tables.sql',
            '2026-06-02-widen-ids-to-bigint.sql',
            '2026-06-13-dispensers-expiration-bigint.sql',
            '2026-06-15-events-data-mediumtext.sql',
            '2026-06-17-pubkeys-add-monotonic-id.sql',
            '2026-07-24-pubkeys-widen-uncompressed.sql',
            '2026-08-10-action-data-utf8mb4.sql'
        ],
        accounted: [
            '2026-08-22-mempool-first-seen.sql'
        ],
        hashes: {
            '2026-08-22-mempool-first-seen.sql':
                '65baa4b8645ac2de43de0291a2e9d0bac3d8dce83f4884894e2da6d19683b729'
        }
    }
};
