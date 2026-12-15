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
 * The sender requires schema-aware QWP ({@code schema_mode=strict}), and the
 * server completed the WebSocket upgrade (HTTP 101) without confirming
 * {@code X-QWP-Schema: enabled}. Fails fast on initial connect (OFF, SYNC, and
 * initial ASYNC) and skips incapable endpoints in multi-endpoint walks, while
 * an already-connected foreground sender retries until a schema-capable
 * endpoint returns.
 */
public final class QwpSchemaMismatchException extends HttpClientException {
    private final String host;
    private final int port;

    public QwpSchemaMismatchException(String host, int port) {
        super("WebSocket upgrade failed: server does not support schema-aware QWP [host=");
        put(host).put(", port=").put(port)
                .put(", echoed=<no X-QWP-Schema header>]");
        this.host = host;
        this.port = port;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }
}
