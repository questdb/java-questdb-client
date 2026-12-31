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

/**
 * QWP egress message-kind discriminator bytes. Mirrors the server-side constants
 * in {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind}. First byte of every
 * egress payload identifies which of the egress message types it carries.
 */
public final class QwpEgressMsgKind {
    /**
     * Server -> client. Connection-scoped cache reset. Body: {@code reset_mask:u8}
     * with bit 0 = SYMBOL dict (the only bit defined). Sent between queries when
     * the dict hits its server-side soft cap. Recipient clears the dict;
     * subsequent RESULT_BATCH delta sections start fresh.
     */
    public static final byte CACHE_RESET = 0x17;
    public static final byte CANCEL = 0x14;
    /**
     * {@code SERVER_INFO.capabilities} bit: the server honours the query-details
     * flags of {@code QUERY_REQUEST.query_flags} -- {@link #QUERY_FLAG_ERROR_POSITION},
     * {@link #QUERY_FLAG_STATS}, {@link #QUERY_FLAG_COUNT_ROWS},
     * {@link #QUERY_FLAG_SKIP_ROWS}, {@link #QUERY_FLAG_MAX_ROWS},
     * {@link #QUERY_FLAG_DESIGNATED_TIMESTAMP} and
     * {@link #QUERY_FLAG_OMIT_BINARY_VALUES}. The client sends those bits only
     * when this bit is set: a server without it ignores them and answers with
     * the baseline frames. The last two came with QWP version 3, after servers
     * that set this bit had shipped, so the client sends them only on a
     * connection that negotiated version 3. Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#CAP_QUERY_DETAILS}.
     */
    public static final int CAP_QUERY_DETAILS = 0x00000010;
    /**
     * {@code SERVER_INFO.capabilities} bit: the server parses the optional
     * {@code query_flags:varint} trailer on {@code QUERY_REQUEST}. The client
     * appends the trailer only when this bit is set. Mirrors the server-side
     * constant {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#CAP_QUERY_FLAGS}.
     */
    public static final int CAP_QUERY_FLAGS = 0x00000002;
    /**
     * {@code SERVER_INFO.capabilities} bit: the server enforces a per-query
     * timeout carried on {@code QUERY_REQUEST}. When set (together with
     * {@link #CAP_QUERY_FLAGS}), a client that wants a timeout sets
     * {@link #QUERY_FLAG_TIMEOUT} and appends {@code timeout_ms:varint} after the
     * {@code query_flags} trailer; the server then ends an over-budget query with
     * a {@code QUERY_ERROR} carrying
     * {@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#STATUS_QUERY_TIMEOUT},
     * leaving the connection open. Released clients (c-questdb-client 7.2.0 and
     * later, and the Python client built on it) read the bit the same way, so no
     * other capability may take it. Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#CAP_QUERY_TIMEOUT}.
     */
    public static final int CAP_QUERY_TIMEOUT = 0x00000008;
    /**
     * {@code SERVER_INFO.capabilities} bit advertising that the frame ends with
     * an additional {@code zone_id:u16_len+utf8} field after {@code node_id}.
     * Mirrors the server-side constant in
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#CAP_ZONE}; the
     * decoder reads the trailer iff this bit is set, otherwise the frame ends
     * after {@code node_id}.
     */
    public static final int CAP_ZONE = 0x00000001;
    public static final byte CREDIT = 0x15;
    /**
     * {@code error_source} value of the {@code QUERY_ERROR} trailer of
     * {@link #QUERY_FLAG_VARIABLES}: the error does not lie in the variables.
     * Its position, when the server reports one, points into the SQL text.
     * Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#ERROR_SOURCE_SQL}.
     */
    public static final byte ERROR_SOURCE_SQL = 0;
    /**
     * {@code error_source} value of the {@code QUERY_ERROR} trailer of
     * {@link #QUERY_FLAG_VARIABLES}: the error lies in the variables the query
     * declared outside its text. Its position, when the server reports one,
     * points into the text of the variables, as the {@code position} of the
     * {@code /exec} HTTP endpoint does when it reports
     * {@code "errorSource":"variables"}. Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#ERROR_SOURCE_VARIABLES}.
     */
    public static final byte ERROR_SOURCE_VARIABLES = 1;
    /**
     * Server -> client. Ack for a successful non-SELECT query. Body:
     * {@code request_id:u64, op_type:u8, rows_affected:varint}.
     */
    public static final byte EXEC_DONE = 0x16;
    /**
     * Designated timestamp index of a result whose columns include no
     * designated timestamp, as the {@code timestamp} of the {@code /exec} HTTP
     * endpoint reports it, and of every result when the index was not requested
     * or not reported. Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#NO_DESIGNATED_TIMESTAMP}.
     */
    public static final int NO_DESIGNATED_TIMESTAMP = -1;
    /**
     * Error position that points nowhere in the SQL text: the position of an
     * error that does not come from the SQL text, such as a {@code CANCEL} the
     * client sent, and of every error when the position was not requested or
     * not reported. A query timeout and a cancellation on the server, such as
     * {@code CANCEL QUERY}, report position 0, as the {@code /exec} HTTP endpoint
     * does.
     */
    public static final int NO_ERROR_POSITION = -1;
    public static final byte QUERY_ERROR = 0x13;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: report the row count of the whole
     * result set, whatever {@link #QUERY_FLAG_SKIP_ROWS} and
     * {@link #QUERY_FLAG_MAX_ROWS} leave out of the stream. {@code RESULT_END}
     * then carries {@code row_count:varint} after {@code total_rows}. Statements
     * that do not produce rows ignore it. Sent only when the server advertised
     * {@link #CAP_QUERY_DETAILS}.
     */
    public static final int QUERY_FLAG_COUNT_ROWS = 0x10;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: report which column of the result
     * is its designated timestamp. {@code RESULT_END} then ends with
     * {@code designated_timestamp:i32}, after the statistics block when
     * {@link #QUERY_FLAG_STATS} is set too: the index of that column in the
     * schema of the result's batches, or {@link #NO_DESIGNATED_TIMESTAMP}.
     * Statements that do not produce rows ignore it. Sent only when the server
     * advertised {@link #CAP_QUERY_DETAILS} on a connection that negotiated
     * {@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#VERSION_3}: a
     * server that advertises it at version 1 ignores the bit and sends no
     * trailer.
     */
    public static final int QUERY_FLAG_DESIGNATED_TIMESTAMP = 0x80;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: report the error position. A
     * {@code QUERY_ERROR} then carries the bare message, without the
     * {@code [n]} prefix of the baseline frame, and ends with
     * {@code position:i32}, the UTF-16 offset into the SQL text the error points
     * at, or {@link #NO_ERROR_POSITION}. The server answers with the baseline
     * frame when it could not read the request's flags. Sent only when the
     * server advertised {@link #CAP_QUERY_DETAILS}.
     */
    public static final int QUERY_FLAG_ERROR_POSITION = 0x04;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: stream at most {@code max_rows}
     * rows. The request carries {@code max_rows:varint} after
     * {@code query_flags}, behind the fields of the lower flag bits: after
     * {@code skip_rows} when {@link #QUERY_FLAG_SKIP_ROWS} is set too. Zero
     * streams only the schema. Statements that do not produce rows ignore it.
     * Sent only when the server advertised {@link #CAP_QUERY_DETAILS}.
     */
    public static final int QUERY_FLAG_MAX_ROWS = 0x40;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: leave the bytes of BINARY values
     * out of the result, as the {@code /exec} HTTP endpoint does, which sends
     * every BINARY value as {@code []}. Every {@code RESULT_BATCH} of the query
     * then carries each non-NULL BINARY value as an empty one, zero bytes long,
     * and a NULL as NULL, in the usual layout of the column. Statements that do
     * not produce rows ignore it. Sent only when the server advertised
     * {@link #CAP_QUERY_DETAILS} on a connection that negotiated
     * {@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#VERSION_3}; any
     * other server sends the values.
     */
    public static final int QUERY_FLAG_OMIT_BINARY_VALUES = 0x100;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: reset the connection-scoped SYMBOL
     * dict before this query, scoping it to the query. Sent only when the server
     * advertised {@link #CAP_QUERY_FLAGS}.
     */
    public static final int QUERY_FLAG_RESET_DICT = 0x01;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: run the query as the service
     * account the request names, and report the account the connection runs as
     * after the query. The request carries
     * {@code service_account:varint_len+utf8} after {@code query_flags}, behind
     * the fields of the lower flag bits: after {@code max_rows} when
     * {@link #QUERY_FLAG_MAX_ROWS} is set too. An empty name runs the query as
     * the user the connection authenticated as. {@code RESULT_END},
     * {@code EXEC_DONE} and {@code QUERY_ERROR} then end with
     * {@code service_account:varint_len+utf8}, after the trailers of the other
     * flags: the account the connection runs as after the query, empty for the
     * user. A {@code QUERY_ERROR} the server sends without having read the
     * request's flags ends with its message instead. Sent only on a connection
     * that negotiated
     * {@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#VERSION_3},
     * when the server advertised {@link #CAP_QUERY_FLAGS}.
     */
    public static final int QUERY_FLAG_SERVICE_ACCOUNT = 0x200;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: leave out the first
     * {@code skip_rows} rows of the result set. The request carries
     * {@code skip_rows:varint} after {@code query_flags}, behind the fields of
     * the lower flag bits: after {@code timeout_ms} when
     * {@link #QUERY_FLAG_TIMEOUT} is set too. Statements that do
     * not produce rows ignore it. Sent only when the server advertised
     * {@link #CAP_QUERY_DETAILS}.
     */
    public static final int QUERY_FLAG_SKIP_ROWS = 0x20;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: report execution statistics.
     * {@code RESULT_END} and {@code EXEC_DONE} then end with
     * {@code compile_ns:varint, execute_ns:varint, count_ns:varint,
     * client_wait_ns:varint, stats_flags:u8}, after {@code row_count} when
     * {@link #QUERY_FLAG_COUNT_ROWS} is set too. See
     * {@link #STATS_FLAG_JIT_COMPILED}. Sent only when the server advertised
     * {@link #CAP_QUERY_DETAILS}.
     */
    public static final int QUERY_FLAG_STATS = 0x08;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: a {@code timeout_ms:varint} field
     * follows the {@code query_flags} varint. A flag that carries a field appends
     * it after {@code query_flags} in ascending order of the flag bits, so
     * {@code timeout_ms} goes ahead of {@code skip_rows} and {@code max_rows}.
     * The server runs the query under that timeout instead of its default
     * {@code query.timeout}. Sent only when the server advertised
     * {@link #CAP_QUERY_TIMEOUT}. Mirrors the server-side constant
     * {@code io.questdb.cutlass.qwp.codec.QwpEgressMsgKind#QUERY_FLAG_TIMEOUT}.
     */
    public static final int QUERY_FLAG_TIMEOUT = 0x02;
    /**
     * {@code QUERY_REQUEST.query_flags} bit: compile the query with variables it
     * declares outside its text, as the {@code variables} parameter of the
     * {@code /exec} HTTP endpoint does. The request carries
     * {@code variables:varint_len+utf8} after {@code query_flags}, behind the
     * fields of the lower flag bits: after {@code service_account} when
     * {@link #QUERY_FLAG_SERVICE_ACCOUNT} is set too. The text holds the
     * assignments of a DECLARE block without the DECLARE keyword, such as
     * {@code @lo := 10, @sym := 'BTC-USD'}, which the server reads as a DECLARE
     * block that opens the query. A {@code QUERY_ERROR} then ends with
     * {@code error_source:u8}, after the trailers of the other flags:
     * {@link #ERROR_SOURCE_VARIABLES} when the error lies in the variables,
     * whose text the {@code position} of {@link #QUERY_FLAG_ERROR_POSITION}
     * then points into, {@link #ERROR_SOURCE_SQL} otherwise. A
     * {@code QUERY_ERROR} the server sends without having read the request's
     * flags ends with its message instead. Sent only on a connection that
     * negotiated
     * {@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#VERSION_3},
     * when the server advertised {@link #CAP_QUERY_FLAGS}: any other server
     * would run the query without the variables.
     */
    public static final int QUERY_FLAG_VARIABLES = 0x400;
    public static final byte QUERY_REQUEST = 0x10;
    /**
     * Reset mask bit: clear the connection-scoped SYMBOL dict.
     */
    public static final byte RESET_MASK_DICT = 0x01;
    public static final byte RESULT_BATCH = 0x11;
    public static final byte RESULT_END = 0x12;
    /**
     * Role value on {@code SERVER_INFO.role}: the authoritative write node.
     */
    public static final byte ROLE_PRIMARY = 1;
    /**
     * Role value on {@code SERVER_INFO.role}: promotion-in-progress. Clients
     * insisting on primary-only reads may still route here; clients needing
     * write-visible reads should wait for {@link #ROLE_PRIMARY}.
     */
    public static final byte ROLE_PRIMARY_CATCHUP = 3;
    /**
     * Role value on {@code SERVER_INFO.role}: the node is a read-only replica
     * that pulls WAL segments from the shared object store. Reads may lag the
     * primary by the replication poll interval plus transport time.
     */
    public static final byte ROLE_REPLICA = 2;
    /**
     * Role value on {@code SERVER_INFO.role}: no replication is configured. The
     * standalone OSS default; behaves like a primary for routing purposes.
     */
    public static final byte ROLE_STANDALONE = 0;
    /**
     * Server -> client. Unsolicited frame delivered as the first QWP message
     * on every WebSocket connection. Body (little-endian): {@code
     * msg_kind:u8, role:u8, epoch:u64, capabilities:u32, server_wall_ns:i64,
     * cluster_id:u16_len+utf8, node_id:u16_len+utf8} followed by an optional
     * {@code zone_id:u16_len+utf8} when the {@link #CAP_ZONE} bit is set in
     * {@code capabilities}. The byte-value 0x17 is claimed by
     * {@link #CACHE_RESET}; SERVER_INFO lives at 0x18.
     */
    public static final byte SERVER_INFO = 0x18;
    /**
     * {@code stats_flags} bit of the {@link #QUERY_FLAG_STATS} block: the query
     * filter runs as JIT-compiled native code.
     */
    public static final byte STATS_FLAG_JIT_COMPILED = 0x01;

    private QwpEgressMsgKind() {
    }
}
