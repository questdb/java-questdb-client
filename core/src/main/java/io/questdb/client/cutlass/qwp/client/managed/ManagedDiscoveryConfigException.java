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

import io.questdb.client.cutlass.line.LineSenderException;

/**
 * Fail-closed configuration exception thrown when parsing a symmetric {@code wss::}
 * managed discovery connect string or validating client certificate SAN identity.
 */
public class ManagedDiscoveryConfigException extends LineSenderException {

    private final ErrorKind errorKind;
    private final String detailKey;

    public ManagedDiscoveryConfigException(ErrorKind errorKind, String message) {
        this(errorKind, null, message, null);
    }

    public ManagedDiscoveryConfigException(ErrorKind errorKind, String detailKey, String message) {
        this(errorKind, detailKey, message, null);
    }

    public ManagedDiscoveryConfigException(ErrorKind errorKind, String detailKey, String message, Throwable cause) {
        super(message, cause);
        this.errorKind = errorKind;
        this.detailKey = detailKey;
    }

    public String getDetailKey() {
        return detailKey;
    }

    public ErrorKind getErrorKind() {
        return errorKind;
    }

    public enum ErrorKind {
        EMPTY,
        TOO_LONG,
        CONTROL_CHARACTER,
        MISSING_SCHEME,
        INVALID_SCHEME,
        UNSUPPORTED_SCHEME,
        INVALID_SYNTAX,
        EMPTY_VALUE,
        DUPLICATE_KEY,
        UNKNOWN_KEY,
        DATA_PLANE_KEY_NOT_ALLOWED,
        SWALLOWED_SECRET_OPTION,
        INVALID_DATA_PLANE_VALUE,
        MISSING_REQUIRED_KEY,
        INLINE_SECRET_FORBIDDEN,
        INVALID_ADDR,
        TOO_MANY_ADDRS,
        DUPLICATE_ADDR,
        INVALID_AUTHORITY,
        INVALID_CLUSTER,
        INVALID_PATH,
        INVALID_STALE_AFTER_MS,
        INVALID_IDENTITY,
        INVALID_STORAGE_NAMESPACE,
        INVALID_DATABASE_ID,
        INVALID_ZONE,
        INVALID_TARGET,
        INVALID_ZONE_POLICY,
        INVALID_TLS_VERIFY,
        INSECURE_TLS_FORBIDDEN,
        CONFLICTING_KEYS,
        UNPAIRED_MTLS_KEY,
        IDENTITY_WITHOUT_MTLS_CERT,
        STRICT_ZONE_POLICY_WITHOUT_ZONE,
        CERT_LOAD_FAILED,
        KEY_LOAD_FAILED,
        NO_VALID_SAN,
        AMBIGUOUS_SAN,
        IDENTITY_NOT_IN_CERT_SANS
    }
}
