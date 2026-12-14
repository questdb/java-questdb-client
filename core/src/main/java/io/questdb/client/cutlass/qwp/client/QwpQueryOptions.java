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

import io.questdb.client.std.str.StringSink;

/**
 * Per-query options of
 * {@link QwpQueryClient#execute(CharSequence, QwpBindSetter, QwpColumnBatchHandler, QwpQueryOptions)}
 * and {@link io.questdb.client.Query#options(QwpQueryOptions)}: a row window
 * that pages through the result set, what the server reports besides the rows
 * -- the row count of the whole result set, execution statistics, the
 * designated timestamp column and the position of an error in the SQL text --
 * and whether it leaves the bytes of BINARY values out. A new instance has
 * every option off, and a query run with it is the same on the wire as one run
 * without options.
 * <p>
 * The row window, the row count, the statistics, the designated timestamp, the
 * error position and leaving out BINARY values need a server that advertises
 * {@link QwpEgressMsgKind#CAP_QUERY_DETAILS}. Against a server without it, the
 * client fails a query that sets a row window, since the server would stream
 * every row, and runs any other query without those options: the handler then
 * sees {@link QwpQueryDetails#hasRowCount()},
 * {@link QwpQueryDetails#hasStats()} and
 * {@link QwpQueryDetails#hasDesignatedTimestampIndex()} false, the position
 * {@link QwpEgressMsgKind#NO_ERROR_POSITION}, and BINARY values in full. The
 * designated timestamp and leaving out BINARY values also need a connection
 * that negotiated QWP version 3: on a version 1 connection, which a server that
 * advertises {@link QwpEgressMsgKind#CAP_QUERY_DETAILS} may still run, the
 * client runs the query without them, and the handler sees
 * {@link QwpQueryDetails#hasDesignatedTimestampIndex()} false and BINARY
 * values in full.
 * <p>
 * The variables need a server that advertises
 * {@link QwpEgressMsgKind#CAP_QUERY_FLAGS} on a connection that negotiated QWP
 * version 3. Against any other, the client fails a query that declares
 * variables before it is sent, since the server would run it without them.
 * <p>
 * The client reads the options when the query starts, so one instance can be
 * reused for any number of queries, and changing it does not affect a query
 * already running. Not thread-safe.
 */
public final class QwpQueryOptions {

    private final StringSink variables = new StringSink();
    private boolean isBinaryValueOmissionRequested;
    private boolean isDesignatedTimestampRequested;
    private boolean isErrorPositionRequested;
    private boolean isRowCountRequested;
    private boolean isStatsRequested;
    private boolean isSymbolDictResetRequested;
    private long maxRows = Long.MAX_VALUE;
    private long skipRows;

    /**
     * Resets every option to its default: no row window, nothing reported
     * besides the rows, and the connection-scoped SYMBOL dictionary kept.
     *
     * @return this instance
     */
    public QwpQueryOptions clear() {
        isBinaryValueOmissionRequested = false;
        isDesignatedTimestampRequested = false;
        isErrorPositionRequested = false;
        isRowCountRequested = false;
        isStatsRequested = false;
        isSymbolDictResetRequested = false;
        maxRows = Long.MAX_VALUE;
        skipRows = 0;
        variables.clear();
        return this;
    }

    /**
     * Copies every option of {@code other} into this instance, or resets them
     * when {@code other} is null.
     *
     * @return this instance
     */
    public QwpQueryOptions copyFrom(QwpQueryOptions other) {
        if (other == null) {
            return clear();
        }
        isBinaryValueOmissionRequested = other.isBinaryValueOmissionRequested;
        isDesignatedTimestampRequested = other.isDesignatedTimestampRequested;
        isErrorPositionRequested = other.isErrorPositionRequested;
        isRowCountRequested = other.isRowCountRequested;
        isStatsRequested = other.isStatsRequested;
        isSymbolDictResetRequested = other.isSymbolDictResetRequested;
        maxRows = other.maxRows;
        skipRows = other.skipRows;
        if (other != this) {
            // clearing first would empty the text a copy of itself reads
            variables.clear();
            variables.put(other.variables);
        }
        return this;
    }

    /**
     * Asks the server to count the rows of the whole result set, whatever the
     * row window leaves out of the stream, as the {@code count} of the
     * {@code /exec} HTTP endpoint does. The count reaches
     * {@link QwpColumnBatchHandler#onEnd(long, long, QwpQueryDetails)}.
     * Statements that do not produce rows report no count. When the row window
     * ends before the result set does, the server reads the rest of the result
     * set to count it, without sending it.
     *
     * @return this instance
     */
    public QwpQueryOptions countRows(boolean isRequested) {
        isRowCountRequested = isRequested;
        return this;
    }

    /**
     * Asks the server which column of the result is its designated timestamp,
     * as the {@code timestamp} of the {@code /exec} HTTP endpoint reports it.
     * The column's index, in the schema of the result's batches, or
     * {@link QwpEgressMsgKind#NO_DESIGNATED_TIMESTAMP} when the result has none,
     * reaches {@link QwpColumnBatchHandler#onEnd(long, long, QwpQueryDetails)}.
     * Statements that do not produce rows report none, and so does a server that
     * does not support it: one without
     * {@link QwpEgressMsgKind#CAP_QUERY_DETAILS}, or a connection that
     * negotiated a QWP version below 3.
     *
     * @return this instance
     */
    public QwpQueryOptions designatedTimestamp(boolean isRequested) {
        isDesignatedTimestampRequested = isRequested;
        return this;
    }

    /**
     * Asks the server for the position of an error in the SQL text, as the
     * {@code position} of the {@code /exec} HTTP endpoint. A failed query then
     * reaches {@link QwpColumnBatchHandler#onError(long, byte, String, int)}
     * with the bare error message, without the {@code [position]} prefix the
     * server puts in front of it otherwise, and the position as a {@code char}
     * index into the SQL text.
     *
     * @return this instance
     */
    public QwpQueryOptions errorPosition(boolean isRequested) {
        isErrorPositionRequested = isRequested;
        return this;
    }

    /**
     * Returns the most rows the query streams, {@link Long#MAX_VALUE} when the
     * stream is unbounded.
     */
    public long getMaxRows() {
        return maxRows;
    }

    /**
     * Returns how many rows the query leaves out at the start of the result set.
     */
    public long getSkipRows() {
        return skipRows;
    }

    /**
     * Returns the variables the query declares outside its text, see
     * {@link #variables(CharSequence)}: empty when it declares none. Valid until
     * the next change of these options.
     */
    public CharSequence getVariables() {
        return variables;
    }

    public boolean isBinaryValueOmissionRequested() {
        return isBinaryValueOmissionRequested;
    }

    public boolean isDesignatedTimestampRequested() {
        return isDesignatedTimestampRequested;
    }

    public boolean isErrorPositionRequested() {
        return isErrorPositionRequested;
    }

    public boolean isRowCountRequested() {
        return isRowCountRequested;
    }

    public boolean isStatsRequested() {
        return isStatsRequested;
    }

    public boolean isSymbolDictResetRequested() {
        return isSymbolDictResetRequested;
    }

    /**
     * Streams at most {@code rows} rows of the result set, after the rows
     * {@link #skipRows(long)} leaves out, like the {@code limit} of the
     * {@code /exec} HTTP endpoint. Zero streams no rows, only the schema.
     * {@link Long#MAX_VALUE}, the default, leaves the stream unbounded.
     * Statements that do not produce rows ignore it.
     *
     * @param rows the most rows to stream, zero or more
     * @return this instance
     * @throws IllegalArgumentException if {@code rows} is negative
     */
    public QwpQueryOptions maxRows(long rows) {
        if (rows < 0) {
            throw new IllegalArgumentException("maxRows must be >= 0 [maxRows=" + rows + ']');
        }
        maxRows = rows;
        return this;
    }

    /**
     * Asks the server to leave the bytes of BINARY values out of the result, as
     * the {@code /exec} HTTP endpoint does, which sends every BINARY value as
     * {@code []}. Every non-NULL BINARY value then reaches the handler empty,
     * zero bytes long, and a NULL stays NULL; the other columns are unchanged.
     * The server neither copies nor sends the bytes. A server that does not
     * support it sends the values in full: one without
     * {@link QwpEgressMsgKind#CAP_QUERY_DETAILS}, or a connection that
     * negotiated a QWP version below 3.
     *
     * @return this instance
     */
    public QwpQueryOptions omitBinaryValues(boolean isRequested) {
        isBinaryValueOmissionRequested = isRequested;
        return this;
    }

    /**
     * Asks the server to reset the connection-scoped SYMBOL dictionary before
     * the query, scoping the dictionary to its symbols. Needs a server that
     * advertises {@link QwpEgressMsgKind#CAP_QUERY_FLAGS}; against any other the
     * dictionary is kept.
     *
     * @return this instance
     */
    public QwpQueryOptions resetSymbolDict(boolean isRequested) {
        isSymbolDictResetRequested = isRequested;
        return this;
    }

    /**
     * Leaves out the first {@code rows} rows of the result set, like the lower
     * bound of the {@code limit} of the {@code /exec} HTTP endpoint. Statements
     * that do not produce rows ignore it.
     *
     * @param rows the rows to leave out, zero or more; zero, the default,
     *             leaves out none
     * @return this instance
     * @throws IllegalArgumentException if {@code rows} is negative
     */
    public QwpQueryOptions skipRows(long rows) {
        if (rows < 0) {
            throw new IllegalArgumentException("skipRows must be >= 0 [skipRows=" + rows + ']');
        }
        skipRows = rows;
        return this;
    }

    /**
     * Asks the server for execution statistics -- the compile, execute, count
     * and client-wait times, and whether the filter is JIT-compiled -- as the
     * {@code timings} and {@code explain} of the {@code /exec} HTTP endpoint
     * report them. They reach
     * {@link QwpColumnBatchHandler#onEnd(long, long, QwpQueryDetails)} or
     * {@link QwpColumnBatchHandler#onExecDone(long, short, long, QwpQueryDetails)};
     * a failed query reports none.
     *
     * @return this instance
     */
    public QwpQueryOptions stats(boolean isRequested) {
        isStatsRequested = isRequested;
        return this;
    }

    @Override
    public String toString() {
        return "QwpQueryOptions{skipRows=" + skipRows
                + ", maxRows=" + maxRows
                + ", countRows=" + isRowCountRequested
                + ", stats=" + isStatsRequested
                + ", errorPosition=" + isErrorPositionRequested
                + ", designatedTimestamp=" + isDesignatedTimestampRequested
                + ", omitBinaryValues=" + isBinaryValueOmissionRequested
                + ", resetSymbolDict=" + isSymbolDictResetRequested
                + ", variables=" + variables
                + '}';
    }

    /**
     * Declares variables for the query outside its text, as the
     * {@code variables} parameter of the {@code /exec} HTTP endpoint does: the
     * assignments of a DECLARE block without the DECLARE keyword, such as
     * {@code @lo := 10, @sym := 'BTC-USD'}. The server reads them as a DECLARE
     * block that opens the query. An error in them reaches
     * {@link QwpColumnBatchHandler#onError(long, byte, String, int, byte)} with
     * {@link QwpEgressMsgKind#ERROR_SOURCE_VARIABLES}, and the position, when the
     * query asked for it with {@link #errorPosition(boolean)}, as a {@code char}
     * index into {@code variables}. The options keep a copy of the text. Null or
     * empty text declares none, the default.
     * <p>
     * Needs a server that advertises {@link QwpEgressMsgKind#CAP_QUERY_FLAGS} on a
     * connection that negotiated QWP version 3. Against any other, the query fails
     * through {@link QwpColumnBatchHandler#onError(long, byte, String, int, byte)}
     * before it is sent, since the server would run it without the variables.
     *
     * @param variables the assignments, or null for none
     * @return this instance
     */
    public QwpQueryOptions variables(CharSequence variables) {
        this.variables.clear();
        if (variables != null) {
            this.variables.put(variables);
        }
        return this;
    }

    /**
     * Returns the {@code query_flags} bits these options ask for, before the
     * client drops the ones the server does not advertise.
     */
    long toQueryFlags() {
        long flags = 0;
        if (isSymbolDictResetRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_RESET_DICT;
        }
        if (isErrorPositionRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION;
        }
        if (isStatsRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_STATS;
        }
        if (isRowCountRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS;
        }
        if (skipRows > 0) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS;
        }
        if (maxRows != Long.MAX_VALUE) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS;
        }
        if (isDesignatedTimestampRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP;
        }
        if (isBinaryValueOmissionRequested) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES;
        }
        if (variables.length() > 0) {
            flags |= QwpEgressMsgKind.QUERY_FLAG_VARIABLES;
        }
        return flags;
    }
}
