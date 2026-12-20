/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 * Copyright (c) 2014-2019 Appsicle
 * Copyright (c) 2019-2026 QuestDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 ******************************************************************************/

package io.questdb.client;

import io.questdb.client.cutlass.line.LineSenderException;
import org.jetbrains.annotations.Nullable;

/**
 * A schema-bound row construction failure with a stable reason.
 *
 * <p>{@link #isRetryable()} returns {@code true} for {@link Reason#SCHEMA_UNAVAILABLE}
 * and {@link Reason#SCHEMA_CHANGED}, and {@code false} for {@link Reason#INVALID_VALUE},
 * {@link Reason#ACCESS_DENIED}, and {@link Reason#UNSUPPORTED_FEATURE}. When thrown by
 * a {@link Sender}, the sender has already rolled back the failed row, so retrying means
 * rebuilding and re-sending that row rather than calling {@link Sender#flush()}.</p>
 */
public class LineSenderSchemaException extends LineSenderException {
    public enum Reason {
        /**
         * The value cannot go into the target column: it does not parse, it is
         * outside the column's range, or the column's type does not accept the
         * setter's input type (including array dimensionality and GEOHASH
         * precision mismatches).
         */
        INVALID_VALUE,
        /**
         * The sender could not obtain the table's schema: the lookup timed out,
         * the connection dropped under it, or the server reported the schema as
         * temporarily unavailable. A later attempt may succeed.
         */
        SCHEMA_UNAVAILABLE,
        /**
         * The server denied this connection access to the table's schema.
         */
        ACCESS_DENIED,
        /**
         * The client does not support this feature, input family, or target
         * column type, or the server's schema is too large to return in a
         * discovery response.
         */
        UNSUPPORTED_FEATURE,
        /**
         * The cached schema rejected a value, and verifying against the server
         * confirmed that the column changed or disappeared (or the table became
         * missing or too large). The sender rolled back the failed row and
         * refreshed its cache; retrying the row flushes any old-typed pending
         * rows and uses the new schema.
         */
        SCHEMA_CHANGED
    }

    private final String columnName;
    private final Reason reason;
    private final String tableName;

    public LineSenderSchemaException(Reason reason, CharSequence message) {
        this(reason, null, null, message);
    }

    public LineSenderSchemaException(
            Reason reason,
            @Nullable String tableName,
            @Nullable String columnName,
            CharSequence message
    ) {
        super(message, isRetryable(reason));
        this.reason = reason;
        this.tableName = tableName;
        this.columnName = columnName;
    }

    /**
     * Returns the offending column name, or {@code null} when the failure applies
     * to the table or connection rather than one column (for example, a table-level
     * lookup timeout or designated-timestamp error).
     */
    @Nullable
    public String getColumnName() {
        return columnName;
    }

    public Reason getReason() {
        return reason;
    }

    /**
     * Returns the target table name, or {@code null} when the failure occurred
     * before a table lookup started (for example, initial connection negotiation).
     */
    @Nullable
    public String getTableName() {
        return tableName;
    }

    private static boolean isRetryable(Reason reason) {
        return reason == Reason.SCHEMA_UNAVAILABLE || reason == Reason.SCHEMA_CHANGED;
    }
}
