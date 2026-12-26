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
 * Thrown when a managed QWP HTTP upgrade is refused before application bytes are sent,
 * including server-side binding/incarnation refusal ({@code 409 stale_incarnation} /
 * {@code superseded} / {@code revision_conflict}), HTTP redirects ({@code 3xx}), silent
 * legacy downgrade (missing/changed {@code X-QWP-Managed-Format}, {@code X-QWP-Managed-Binding},
 * or {@code X-QWP-Durable-Ack} on HTTP 101), or local header-capacity misconfiguration.
 */
public final class QwpManagedHandshakeRefusedException extends HttpClientException {
    private final String errorCode;
    private final String mismatchField;
    private final boolean retriable;
    private final int statusCode;

    public QwpManagedHandshakeRefusedException(
            int statusCode,
            String errorCode,
            String mismatchField,
            boolean retriable,
            String message
    ) {
        super(message);
        this.statusCode = statusCode;
        this.errorCode = errorCode;
        this.mismatchField = mismatchField;
        this.retriable = retriable;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public String getMismatchField() {
        return mismatchField;
    }

    public int getStatusCode() {
        return statusCode;
    }

    /**
     * {@code true} when a fresh discovery lookup can resolve this refusal (e.g., {@code 409}
     * incarnation/grant/endpoint_reuse conflict, {@code 503 authority_unavailable}, or missing
     * managed echo during a rolling failover). {@code false} for local configuration defects.
     */
    public boolean isRetriable() {
        return retriable;
    }
}
