/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.client.cutlass.qwp.client;

import io.questdb.client.cutlass.http.client.HttpClientException;

/**
 * The server completed the WebSocket upgrade (HTTP 101) but did not confirm a
 * required client capability (such as durable ack or strict transactions).
 * <p>
 * Extends {@link HttpClientException} directly (not
 * {@link io.questdb.client.cutlass.http.client.WebSocketUpgradeException}) so a
 * genuine capability gap stays distinct from a transient 421 role reject across
 * mixed-endpoint sweeps. Sync and off initial connects fail fast; an async
 * initial connect latches a terminal error before sending any frame; after a
 * sender has connected once, foreground reconnects ride out a temporary
 * capability gap under store-and-forward Invariant B (for example during a
 * rolling upgrade); orphan drainers apply a bounded settle budget before
 * quarantining the slot.
 */
public abstract class QwpCapabilityMismatchException extends HttpClientException {
    private final String host;
    private final int port;

    protected QwpCapabilityMismatchException(String host, int port, String message) {
        super(message);
        this.host = host;
        this.port = port;
    }

    /**
     * Short human-readable name of the missing server capability (for example
     * {@code "durable-ack"} or {@code "strict-transaction"}), used in log and
     * sentinel messages.
     */
    public abstract String getCapabilityName();

    /**
     * Short error prefix (for example {@code "durable-ack-mismatch"} or
     * {@code "strict-transaction-mismatch"}), used in {@code SenderError}
     * messages and logs.
     */
    public abstract String getErrorPrefix();

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }
}
