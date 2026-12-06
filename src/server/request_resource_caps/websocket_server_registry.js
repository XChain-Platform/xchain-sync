// Copyright © 2025–2026 Dankest, LLC
// Based on XChain Platform by Dankest, LLC – https://dankest.llc
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of XChain Platform. Licensed under the GNU Affero
// General Public License v3.0 or later; see LICENSE.md. A commercial
// license (without AGPL source-disclosure terms) is available -
// contact legal@dankest.llc.

'use strict';

const DefaultWebSocket = require('ws');
const { CappedWebSocket } = require('../capped_websocket.js');

const WS_SUBSCRIBER_MAX_PAYLOAD = 64 * 1024;

function subscriber({ WebSocket = DefaultWebSocket, backpressure = 16 * 1024 * 1024 } = {}) {
    return new WebSocket.Server({
        noServer: true,
        maxPayload: WS_SUBSCRIBER_MAX_PAYLOAD,
        WebSocket: CappedWebSocket,
        maxBufferedBytes: 4 * backpressure
    });
}

const websocketServerFactories = Object.freeze({ subscriber });

module.exports = { WS_SUBSCRIBER_MAX_PAYLOAD, websocketServerFactories };
