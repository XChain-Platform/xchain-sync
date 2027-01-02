// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

// Provides the sample link and mapping rows and a replica applier over a stubbed
// database. One part of linked_file_rows.test.

const sinon = require('sinon');
const ClientApplier = require('../../../../src/client/applier');
const Utility = require('../../../../src/util');

const LINK = { action_index: 41, coin1_id: 1, coin1_action_index: 7, coin2_id: 1, coin2_action_index: 3, status_id: 1 };
const OLDER = [{ action_index: 7, type_id: 1, id: 11 }, { action_index: 7, type_id: 1, id: 12 }];
const fault = (errno) => Object.assign(new Error('e' + errno), { errno });

// An applier whose database records the deletes and inserts it is asked for.
function makeReplica() {
    const db = { dbType: 'indexer', deleteRowsByKeyValues: sinon.stub().resolves(), insertRowValues: sinon.stub().resolves() };
    return { db, applier: new ClientApplier(db, new Utility(), 'bitcoin', 'regtest') };
}

module.exports = { LINK, OLDER, fault, makeReplica };
