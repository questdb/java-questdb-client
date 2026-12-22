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
 * Thrown when managed discovery cannot authorize a fresh QWP connect/reconnect attempt
 * ({@code quorum_lost_reconnect}, {@code no_active}, {@code refused}, or {@code delayed_lookup}
 * cancellation). The sender NEVER falls back to a cached address.
 */
public final class QwpManagedDiscoveryUnavailableException extends HttpClientException {
    private final String code;
    private final Reason reason;

    public QwpManagedDiscoveryUnavailableException(Reason reason, String code, String message) {
        this(reason, code, message, null);
    }

    public QwpManagedDiscoveryUnavailableException(Reason reason, String code, String message, Throwable cause) {
        super(message);
        this.reason = reason;
        this.code = code;
        if (cause != null) {
            initCause(cause);
        }
    }

    public String getCode() {
        return code;
    }

    public Reason getReason() {
        return reason;
    }

    public boolean isRefused() {
        return reason == Reason.REFUSED;
    }

    public enum Reason {
        CANCELLED,
        /**
         * No coordinator gave a usable answer: none could be reached, or the last one tried failed the TLS
         * handshake, timed out, broke the protocol or was too busy.
         */
        LOOKUP_FAILED,
        NO_ACTIVE_PRIMARY,
        /**
         * A coordinator answered that it has no quorum.
         */
        QUORUM_UNAVAILABLE,
        REFUSED,
        SUPERSEDED_BY_NEWER_OBSERVATION
    }
}
