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

package io.questdb.client.cutlass.qwp.client.managed;

/**
 * Typed protocol, framing, cursor, or canonical-JSON validation error for managed QWP control
 * ({@code mc/1}).
 */
public final class ManagedProtocolException extends RuntimeException {
    private final Kind kind;

    public ManagedProtocolException(Kind kind, String message) {
        super(message);
        this.kind = kind;
    }

    public ManagedProtocolException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = kind;
    }

    public Kind getKind() {
        return kind;
    }

    public enum Kind {
        AUTHORITY_MISMATCH,
        BINDING_INVALID,
        BINDING_TOO_LARGE,
        CONFLICTING_HISTORY,
        CONFLICTING_LEADER_IN_TERM,
        DATABASE_MISMATCH,
        DATABASE_REGRESSION,
        DUPLICATE_JSON_KEY,
        FLOAT_NOT_ALLOWED,
        HEADER_TOO_LARGE,
        INDEX_REGRESSION,
        INVALID_JSON,
        MESSAGE_TOO_LARGE,
        MISSING_REQUIRED_FIELD,
        NON_CANONICAL_JSON,
        REDIRECT_REFUSED,
        REQUEST_ID_MISMATCH,
        SCOPE_MISMATCH,
        STREAM_ID_INVALID,
        TERM_REGRESSION,
        UNEXPECTED_FIELD,
        UNSUPPORTED_FORMAT,
        WEBSOCKET_PROTOCOL_ERROR
    }
}
