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

package io.questdb.client.cutlass.qwp.protocol;

/**
 * Constants for the QWP v1 binary protocol.
 * <p>
 * All little-endian encoding in this protocol is byte-level: multi-byte and
 * multi-word values are stored with the least significant byte at the lowest
 * address.
 */
public final class QwpConstants {
    /**
     * Client identifier sent in the X-QWP-Client-Id upgrade header.
     */
    public static final String CLIENT_ID = "java/1.0.2";
    /**
     * The highest QWP version the query client speaks, {@link #VERSION_3}. The
     * sender stays at {@link #VERSION}.
     */
    public static final byte EGRESS_MAX_VERSION = 3;
    /**
     * Flag bit: defer WAL commit. The server appends rows to WAL writers
     * but skips the commit until a subsequent message without this flag.
     */
    public static final byte FLAG_DEFER_COMMIT = 0x01;
    /**
     * Flag bit: Delta symbol dictionary encoding enabled.
     * When set, symbol columns use global IDs and send only new dictionary entries.
     */
    public static final byte FLAG_DELTA_SYMBOL_DICT = 0x08;
    /**
     * Flag bit: Gorilla timestamp encoding enabled.
     */
    public static final byte FLAG_GORILLA = 0x04;
    /**
     * Flag bit: payload region after the prelude is zstd-compressed. Set only
     * when the handshake negotiated zstd compression. Mirror of the server-side
     * constant; see the server QwpConstants for the full description.
     */
    public static final byte FLAG_ZSTD = 0x10;
    /**
     * Offset of flags byte in header.
     */
    public static final int HEADER_OFFSET_FLAGS = 5;
    /**
     * Size of the message header in bytes.
     */
    public static final int HEADER_SIZE = 12;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are TIMESTAMP values, microseconds
     * since the epoch, both inclusive.
     */
    public static final byte INTERVAL_UNIT_MICROS = 1;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are TIMESTAMP_NS values,
     * nanoseconds since the epoch, both inclusive.
     */
    public static final byte INTERVAL_UNIT_NANOS = 2;
    /**
     * {@link #TYPE_INTERVAL} unit: the bounds are plain integers, the operands
     * of the {@code lo:hi} range that slices arrays. The range includes
     * {@code lo} and excludes {@code hi}, so {@code arr[1:3]} takes the first
     * two elements of {@code arr}.
     */
    public static final byte INTERVAL_UNIT_RAW = 0;
    /**
     * Magic bytes for QWP v1 message: "QWP1" (ASCII).
     */
    public static final int MAGIC_MESSAGE = 0x31505751; // "QWP1" in little-endian
    /**
     * Maximum columns per table. Must match the server-side constant of
     * the same name so the client can produce an error before sending to
     * the server and finding out.
     */
    public static final int MAX_COLUMNS_PER_TABLE = 2048;
    /**
     * Maximum column name length in bytes. Mirrors the server's same-named
     * constant so the decoder can reject hostile or malformed wire bytes that
     * advertise an oversized name length.
     */
    public static final int MAX_COLUMN_NAME_LENGTH = 127;
    /**
     * Maximum number of distinct symbol values a sender's global symbol dictionary
     * may hold. Mirrors the server-side {@code QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE}
     * (questdb OSS): the ingress decoder rejects any delta or catch-up frame whose
     * {@code deltaStartId + deltaCount} exceeds this limit, and classifies the
     * rejection as a parse error, which the sender treats as terminal. The producer
     * therefore enforces the cap at registration time ({@code GlobalSymbolDictionary#getOrAddSymbol}),
     * before the row is buffered, so everything already buffered always references
     * ids the server will accept.
     * <p>
     * NOT the result-direction cap: {@code QwpResultBatchDecoder.MAX_CONN_DICT_SIZE}
     * (8,388,608) governs server-to-client result batches and is unrelated.
     * <p>
     * Compatibility: servers released before QuestDB 10.0.0 cap their
     * dictionary at 1,000,000, and QWP has no wire-level negotiation of the
     * limit -- a dictionary this client lets grow past 1M is rejected by
     * those servers as a terminal parse error. Reachable on defaults: each
     * recycle raises the re-arm bar to twice the dictionary size at the
     * swap, capped at half of this constant, so an unbounded-cardinality
     * producer's dictionary grows to 1M entries per epoch. Only 10.0.0+
     * servers are supported.
     */
    public static final int MAX_SYMBOL_DICTIONARY_SIZE = 2_000_000;
    /**
     * Maximum table name length in bytes. Mirrors the server's same-named
     * constant; used by the decoder to reject malformed wire bytes.
     */
    public static final int MAX_TABLE_NAME_LENGTH = 127;
    /**
     * Status byte on a {@code QUERY_ERROR} frame: the query was cancelled,
     * either by a client {@code CANCEL} frame or by explicit server-side
     * cancel. Egress extension of the ingress {@code STATUS_*} namespace
     * (0x00-0x09).
     */
    public static final byte STATUS_CANCELLED = 0x0A;
    /**
     * Status byte on a {@code QUERY_ERROR} frame: a server-side limit was hit
     * (query timeout, memory cap, circuit breaker, OOM). Egress extension of
     * the ingress {@code STATUS_*} namespace (0x00-0x09).
     */
    public static final byte STATUS_LIMIT_EXCEEDED = 0x0B;
    /**
     * Status byte on a {@code QUERY_ERROR} frame: the query ran past its
     * per-query timeout. Sent by a server that enforces the timeout carried on
     * {@code QUERY_REQUEST} (see {@code QwpEgressMsgKind#CAP_QUERY_TIMEOUT}).
     * The connection stays usable for the next query. Egress extension of the
     * ingress {@code STATUS_*} namespace; the next free value after
     * {@code STATUS_DICTIONARY_GAP} (0x0D).
     */
    public static final byte STATUS_QUERY_TIMEOUT = 0x0E;
    /**
     * Column type: BINARY (length-prefixed opaque bytes).
     * Wire format: identical to VARCHAR — (N+1) x uint32 offsets + concatenated bytes.
     */
    public static final byte TYPE_BINARY = 0x17;
    /**
     * Column type: BOOLEAN (1 bit per value, packed).
     */
    public static final byte TYPE_BOOLEAN = 0x01;
    /**
     * Column type: BYTE (int8).
     */
    public static final byte TYPE_BYTE = 0x02;
    /**
     * Column type: CHAR (2-byte UTF-16 code unit).
     */
    public static final byte TYPE_CHAR = 0x16;
    /**
     * Column type: DATE (int64 milliseconds since epoch).
     */
    public static final byte TYPE_DATE = 0x0B;
    /**
     * Column type: DECIMAL128 (16 bytes, 38 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (16B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema adds the precision (1B) after the type code.
     */
    public static final byte TYPE_DECIMAL128 = 0x14;
    /**
     * Column type: DECIMAL256 (32 bytes, 77 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (32B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema adds the precision (1B) after the type code.
     */
    public static final byte TYPE_DECIMAL256 = 0x15;
    /**
     * Column type: DECIMAL64 (8 bytes, 18 digits precision).
     * Wire format: [scale (1B)] + [little-endian unscaled value (8B)]. On a
     * connection that negotiated {@link #VERSION_3}, the column's descriptor
     * in the schema adds the precision (1B) after the type code.
     */
    public static final byte TYPE_DECIMAL64 = 0x13;
    /**
     * Column type: DOUBLE (IEEE 754 float64).
     */
    public static final byte TYPE_DOUBLE = 0x07;
    /**
     * Column type: DOUBLE_ARRAY (N-dimensional array of IEEE 754 float64).
     * Wire format: [nDims (1B)] [dim1_len (4B)]...[dimN_len (4B)] [flattened values (LE)].
     * On a connection that negotiated {@link #VERSION_3}, the column's
     * descriptor in the schema adds the dimensions of its type (1B) after the
     * type code, 0 when the type leaves them open.
     */
    public static final byte TYPE_DOUBLE_ARRAY = 0x11;
    /**
     * Column type: FLOAT (IEEE 754 float32).
     */
    public static final byte TYPE_FLOAT = 0x06;
    /**
     * Column type: GEOHASH (varint bits + packed geohash).
     */
    public static final byte TYPE_GEOHASH = 0x0E;
    /**
     * Column type: INT (int32, little-endian).
     */
    public static final byte TYPE_INT = 0x04;
    /**
     * Column type: INTERVAL, two int64 bounds in the unit
     * {@code QwpColumnBatch.getIntervalUnit} names. TIMESTAMP and TIMESTAMP_NS
     * bounds are both inclusive; a raw {@code lo:hi} range excludes its upper
     * bound, see {@link #INTERVAL_UNIT_RAW}. Query results carry it on a
     * connection that negotiated {@link #VERSION_3}. Wire format: the null flag
     * and bitmap, a 1-byte unit ({@link #INTERVAL_UNIT_RAW},
     * {@link #INTERVAL_UNIT_MICROS} or {@link #INTERVAL_UNIT_NANOS}), then lo
     * and hi, little-endian, for each non-null value.
     */
    public static final byte TYPE_INTERVAL = 0x19;
    /**
     * Column type: IPv4 (32-bit address). Wire format: 4 bytes LE, identical to INT.
     * NULL is signalled via the standard null bitmap.
     */
    public static final byte TYPE_IPv4 = 0x18;
    /**
     * Column type: LONG (int64, little-endian).
     */
    public static final byte TYPE_LONG = 0x05;
    /**
     * Column type: LONG128, a 128-bit value as two int64 halves. Query results
     * carry it on a connection that negotiated {@link #VERSION_3}. Wire format:
     * the null flag and bitmap, then the low and the high half, little-endian,
     * of each non-null value, as UUID. A value whose two halves are both
     * {@code Long.MIN_VALUE} arrives as NULL.
     */
    public static final byte TYPE_LONG128 = 0x1C;
    /**
     * Column type: LONG256 (32 bytes, little-endian).
     */
    public static final byte TYPE_LONG256 = 0x0D;
    /**
     * Column type: LONG_ARRAY (N-dimensional array of int64).
     * Wire format: [nDims (1B)] [dim1_len (4B)]...[dimN_len (4B)] [flattened values (LE)].
     * On a connection that negotiated {@link #VERSION_3}, the column's
     * descriptor in the schema adds the dimensions of its type (1B) after the
     * type code, 0 when the type leaves them open.
     */
    public static final byte TYPE_LONG_ARRAY = 0x12;
    /**
     * Column type: NULL, the type of an untyped NULL such as the {@code NULL}
     * and {@code NaN} literals, whose every value is NULL. Query results carry
     * it on a connection that negotiated {@link #VERSION_3}. Wire format:
     * nothing, the column has no data in a table block, not even the null flag.
     */
    public static final byte TYPE_NULL = 0x1A;
    /**
     * Column type: SHORT (int16, little-endian).
     */
    public static final byte TYPE_SHORT = 0x03;
    /**
     * Column type: STRING, QuestDB's UTF-16 string type, as UTF-8 on the wire.
     * Query results carry it on a connection that negotiated
     * {@link #VERSION_3}; a version 1 connection sends a STRING column as
     * {@link #TYPE_VARCHAR}. Wire format: identical to VARCHAR -- (N+1) x
     * uint32 offsets + concatenated UTF-8 bytes.
     */
    public static final byte TYPE_STRING = 0x1B;
    /**
     * Column type: SYMBOL (dictionary-encoded string).
     */
    public static final byte TYPE_SYMBOL = 0x09;
    /**
     * Column type: TIMESTAMP (int64 microseconds since epoch).
     * Use this for timestamps beyond nanosecond range (year > 2262).
     */
    public static final byte TYPE_TIMESTAMP = 0x0A;
    /**
     * Column type: TIMESTAMP_NANOS (int64 nanoseconds since epoch).
     * Use this for full nanosecond precision (limited to years 1677-2262).
     */
    public static final byte TYPE_TIMESTAMP_NANOS = 0x10;
    /**
     * Column type: UUID (16 bytes, little-endian).
     */
    public static final byte TYPE_UUID = 0x0C;
    /**
     * Column type: VARCHAR (length-prefixed UTF-8, aux storage).
     */
    public static final byte TYPE_VARCHAR = 0x0F;
    /**
     * The first QWP protocol version, and the only one ingress speaks. The wire
     * carries the version in the per-frame header at offset 4; on ingress both
     * directions write {@code 1} and validate {@code == 1}. The
     * {@code X-QWP-Max-Version} handshake header negotiates it; the query
     * endpoint goes up to {@link #EGRESS_MAX_VERSION}.
     */
    public static final byte VERSION = 1;
    /**
     * QWP version 2, which the client does not speak. QuestDB 9.4.0 to 9.4.2
     * negotiate it on the query endpoint for an earlier wire format: version 1
     * with the {@code SERVER_INFO} frame, and table blocks that carry a schema
     * mode and a schema id. The client rejects it at the upgrade, see
     * {@link #isSupportedVersion}, so it fails to connect to those servers
     * rather than misread their frames. The version after {@link #VERSION} is
     * {@link #VERSION_3}.
     */
    public static final byte VERSION_2_RETIRED = 2;
    /**
     * QWP version 3, which only the query endpoint negotiates. Its query
     * results may carry INTERVAL, NULL and LONG128 columns,
     * {@link #TYPE_INTERVAL}, {@link #TYPE_NULL} and {@link #TYPE_LONG128}; on a
     * version 1 connection a query whose result has a column of any of these
     * types fails. A STRING column arrives as {@link #TYPE_STRING}, not as
     * {@link #TYPE_VARCHAR}, and the column descriptors of the schema name the
     * precision of a DECIMAL column and the dimensions of an array column, one
     * byte after the type code.
     */
    public static final byte VERSION_3 = 3;

    private QwpConstants() {
        // utility class
    }

    /**
     * Returns the per-value size in bytes as encoded on the wire. BOOLEAN returns 0
     * because it is bit-packed (1 bit per value). GEOHASH returns -1 because it uses
     * variable-width encoding (varint precision + ceil(precision/8) bytes per value).
     * <p>
     * This is distinct from the in-memory buffer stride used by the client's
     * {@code QwpTableBuffer.elementSizeInBuffer()}.
     *
     * @param typeCode the column type code (without nullable flag)
     * @return size in bytes, 0 for bit-packed (BOOLEAN), or -1 for variable-width types
     */
    public static int getFixedTypeSize(byte typeCode) {
        switch ((int) typeCode) {
            case TYPE_BOOLEAN:
                return 0; // Special: bit-packed
            case TYPE_BYTE:
                return 1;
            case TYPE_SHORT:
            case TYPE_CHAR:
                return 2;
            case TYPE_INT:
            case TYPE_IPv4:
            case TYPE_FLOAT:
                return 4;
            case TYPE_LONG:
            case TYPE_DOUBLE:
            case TYPE_TIMESTAMP:
            case TYPE_TIMESTAMP_NANOS:
            case TYPE_DATE:
            case TYPE_DECIMAL64:
                return 8;
            case TYPE_UUID:
            case TYPE_LONG128:
            case TYPE_DECIMAL128:
            case TYPE_INTERVAL:
                return 16;
            case TYPE_LONG256:
            case TYPE_DECIMAL256:
                return 32;
            case TYPE_GEOHASH:
                return -1; // Variable width: varint precision + packed values
            default:
                return -1; // Variable width
        }
    }

    /**
     * Returns a human-readable name for the type code.
     *
     * @param typeCode the column type code
     * @return type name
     */
    public static String getTypeName(byte typeCode) {
        String name;
        switch ((int) typeCode) {
            case TYPE_BOOLEAN:
                name = "BOOLEAN";
                break;
            case TYPE_BYTE:
                name = "BYTE";
                break;
            case TYPE_SHORT:
                name = "SHORT";
                break;
            case TYPE_CHAR:
                name = "CHAR";
                break;
            case TYPE_INT:
                name = "INT";
                break;
            case TYPE_IPv4:
                name = "IPv4";
                break;
            case TYPE_LONG:
                name = "LONG";
                break;
            case TYPE_FLOAT:
                name = "FLOAT";
                break;
            case TYPE_DOUBLE:
                name = "DOUBLE";
                break;
            case TYPE_SYMBOL:
                name = "SYMBOL";
                break;
            case TYPE_STRING:
                name = "STRING";
                break;
            case TYPE_TIMESTAMP:
                name = "TIMESTAMP";
                break;
            case TYPE_TIMESTAMP_NANOS:
                name = "TIMESTAMP_NANOS";
                break;
            case TYPE_DATE:
                name = "DATE";
                break;
            case TYPE_UUID:
                name = "UUID";
                break;
            case TYPE_LONG128:
                name = "LONG128";
                break;
            case TYPE_LONG256:
                name = "LONG256";
                break;
            case TYPE_GEOHASH:
                name = "GEOHASH";
                break;
            case TYPE_VARCHAR:
                name = "VARCHAR";
                break;
            case TYPE_DOUBLE_ARRAY:
                name = "DOUBLE_ARRAY";
                break;
            case TYPE_LONG_ARRAY:
                name = "LONG_ARRAY";
                break;
            case TYPE_DECIMAL64:
                name = "DECIMAL64";
                break;
            case TYPE_DECIMAL128:
                name = "DECIMAL128";
                break;
            case TYPE_DECIMAL256:
                name = "DECIMAL256";
                break;
            case TYPE_INTERVAL:
                name = "INTERVAL";
                break;
            case TYPE_NULL:
                name = "NULL";
                break;
            default:
                name = "UNKNOWN(" + (int) typeCode + ")";
                break;
        }
        return name;
    }

    /**
     * Returns true if the type code represents a fixed-width type.
     *
     * @param typeCode the column type code (without nullable flag)
     * @return true if fixed-width
     */
    public static boolean isFixedWidthType(byte typeCode) {
        return (int) typeCode == TYPE_BOOLEAN ||
                (int) typeCode == TYPE_BYTE ||
                (int) typeCode == TYPE_SHORT ||
                (int) typeCode == TYPE_CHAR ||
                (int) typeCode == TYPE_INT ||
                (int) typeCode == TYPE_IPv4 ||
                (int) typeCode == TYPE_LONG ||
                (int) typeCode == TYPE_FLOAT ||
                (int) typeCode == TYPE_DOUBLE ||
                (int) typeCode == TYPE_TIMESTAMP ||
                (int) typeCode == TYPE_TIMESTAMP_NANOS ||
                (int) typeCode == TYPE_DATE ||
                (int) typeCode == TYPE_UUID ||
                (int) typeCode == TYPE_LONG128 ||
                (int) typeCode == TYPE_LONG256 ||
                (int) typeCode == TYPE_DECIMAL64 ||
                (int) typeCode == TYPE_DECIMAL128 ||
                (int) typeCode == TYPE_DECIMAL256 ||
                (int) typeCode == TYPE_INTERVAL;
    }

    /**
     * Returns true if the client speaks QWP {@code version} on a connection
     * whose upgrade asked for {@code maxVersion} at most: a version from
     * {@link #VERSION} to {@code maxVersion}, other than
     * {@link #VERSION_2_RETIRED}.
     *
     * @param version    the version a server negotiated, or a frame carries
     * @param maxVersion the highest version the client asked for
     * @return true if the client speaks the version
     */
    public static boolean isSupportedVersion(int version, int maxVersion) {
        return version >= VERSION && version <= maxVersion && version != VERSION_2_RETIRED;
    }
}
