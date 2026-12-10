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

package io.questdb.client.cutlass.qwp.protocol;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cairo.MicrosTimestampDriver;
import io.questdb.client.cairo.NanosTimestampDriver;
import io.questdb.client.cairo.TableUtils;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.line.array.DoubleArray;
import io.questdb.client.std.Chars;
import io.questdb.client.std.Decimal;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.client.std.Decimals;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.bytes.DirectByteSlice;
import io.questdb.client.std.fastdouble.FastDoubleParser;
import io.questdb.client.std.fastdouble.FastFloatParser;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.std.str.Utf8StringSink;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static io.questdb.client.LineSenderSchemaException.Reason.ACCESS_DENIED;
import static io.questdb.client.LineSenderSchemaException.Reason.INVALID_VALUE;
import static io.questdb.client.LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE;
import static io.questdb.client.LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE;

/**
 * Converts supported input values against one immutable server schema result
 * and appends them to a caller-owned {@link QwpTableBuffer}. A confirmed
 * missing table, or a column absent from a known schema, is inferred from the
 * first effective supported input value.
 *
 * <p>This binding does not own the buffer or its row lifecycle and is not
 * thread-safe. The caller completes rows, encodes data and closes the buffer.
 * After a setter failure, the caller must invoke both
 * {@link QwpTableBuffer#cancelCurrentRow()} and
 * {@link QwpTableBuffer#rollbackUncommittedColumns()} before continuing or
 * completing another row. {@link QwpTableBuffer#reset()} preserves the binding;
 * {@link QwpTableBuffer#clear()} invalidates it.</p>
 *
 * <p>The caller must encode the buffer with the matching symbol-dictionary
 * family: local dictionaries for ownerless buffers, or the owning sender's
 * corresponding global dictionary for sender-backed buffers.</p>
 */
public final class QwpSchemaBinding {
    private static final int FIRST_DASH = 8;
    private static final int SECOND_DASH = 13;
    private static final int THIRD_DASH = 18;
    private static final int FOURTH_DASH = 23;
    private static final int UUID_LENGTH = 36;

    private final QwpTableBuffer buffer;
    // Name of the KNOWN schema's designated timestamp column, or null. Named writes to
    // it share the unnamed designated timestamp wire column with designatedTimestamp().
    private final String designatedName;
    private final QwpSchemaResponse schema;
    private final String tableName;
    private int rejectedColumnIndex = -1;
    private Decimal256 decimalTextScratch;
    private StringSink charTextSink;
    private StringSink floatingTextSink;
    private StringSink numericTextSink;
    private Utf8StringSink timestampTextSink;
    private StringSink uuidTextSink;

    /**
     * Attaches {@code schema} to an empty, unbound caller-owned buffer. The
     * caller must correlate a
     * positive request id with its DESCRIBE table, or obtain request-id-zero
     * schema from the matching named write-feedback entry.
     */
    public QwpSchemaBinding(QwpTableBuffer buffer, QwpSchemaResponse schema) {
        if (buffer == null) {
            throw new NullPointerException("buffer");
        }
        String tableName = buffer.getTableName();
        if (tableName == null || !TableUtils.isValidTableName(tableName, QwpSchemaProtocol.MAX_NAME_UTF16_LENGTH)) {
            throw new IllegalArgumentException("invalid table name");
        }
        if (schema == null) {
            throw new NullPointerException("schema");
        }
        this.tableName = tableName;
        this.schema = schema;
        requireUsableSchema();
        int designatedIndex = schema.getDesignatedIndex();
        this.designatedName = schema.getResult() == QwpSchemaProtocol.RESULT_KNOWN && designatedIndex >= 0
                ? schema.getColumnName(designatedIndex)
                : null;
        this.buffer = buffer;
        buffer.attachSchemaBinding(this);
    }

    /**
     * Appends an owned copy of a BINARY value to an exact BINARY target.
     * The caller retains the class-level row-cancellation and uncommitted-column rollback
     * responsibility on failure.
     */
    public QwpSchemaBinding binaryColumn(CharSequence name, byte[] value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer column = targetColumn(name, "BINARY", ColumnType.BINARY);
        if (column == null) {
            return this;
        }
        if (value == null) {
            throw error(INVALID_VALUE, name, "BINARY", (int) ColumnType.BINARY, "binary value cannot be null");
        }
        column.addBinary(value);
        return this;
    }

    public QwpSchemaBinding decimalColumn(CharSequence name, Decimal64 value) {
        return decimalColumn(name, value, "DECIMAL64", QwpConstants.TYPE_DECIMAL64);
    }

    public QwpSchemaBinding decimalColumn(CharSequence name, Decimal128 value) {
        return decimalColumn(name, value, "DECIMAL128", QwpConstants.TYPE_DECIMAL128);
    }

    public QwpSchemaBinding decimalColumn(CharSequence name, Decimal256 value) {
        return decimalColumn(name, value, "DECIMAL256", QwpConstants.TYPE_DECIMAL256);
    }

    /**
     * Parses the public textual-decimal overload after target selection and
     * duplicate suppression, then applies the same DECIMAL256 conversion rules
     * as the typed overload. The caller owns {@code scratch}; this binding does
     * not retain it.
     */
    public QwpSchemaBinding decimalColumn(CharSequence name, CharSequence value, Decimal256 scratch) {
        buffer.requireSchemaBinding(this);
        if (value == null || value.length() == 0) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "DECIMAL256");
        int targetType = targetType(index, ColumnType.DECIMAL256);
        if (index < 0) {
            if (!isInferredWritable(existing, name, "DECIMAL256", QwpConstants.TYPE_DECIMAL256)) {
                return this;
            }
            parseDecimalText(name, value, scratch, targetType);
            // Keep the legacy public-overload contract: infer DECIMAL256 at
            // the parsed natural scale. A parsed special is an effective
            // null but does not pin the scale of a later finite value.
            appendInferredDecimal(claimInferred(existing, name, QwpConstants.TYPE_DECIMAL256), name, scratch, "DECIMAL256");
            return this;
        }
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "DECIMAL256", index, targetType);
        if (column == null) {
            return this;
        }
        if (!ColumnType.isDecimal(targetType)
                && targetType != ColumnType.STRING && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "DECIMAL256", targetType, "conversion is not implemented");
        }
        parseDecimalText(name, value, scratch, targetType);
        if (scratch.isNull()) {
            if (ColumnType.isDecimal(targetType)) {
                column.addSchemaDecimalNull(ColumnType.getDecimalScale(targetType));
            } else {
                column.addNull();
            }
            return this;
        }
        return appendDecimal(column, name, scratch, "DECIMAL256", targetType);
    }

    /** Appends an owned copy of the bytes addressed by {@code slice}. */
    public QwpSchemaBinding binaryColumn(CharSequence name, DirectByteSlice slice) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer column = targetColumn(name, "BINARY", ColumnType.BINARY);
        if (column == null) {
            return this;
        }
        if (slice == null) {
            throw error(INVALID_VALUE, name, "BINARY", (int) ColumnType.BINARY, "binary slice cannot be null");
        }
        appendBinary(name, column, slice.ptr(), slice.size());
        return this;
    }

    /**
     * Appends an owned copy of {@code [ptr, ptr + len)}. The source memory need only remain
     * valid for the duration of this call.
     */
    public QwpSchemaBinding binaryColumn(CharSequence name, long ptr, long len) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer column = targetColumn(name, "BINARY", ColumnType.BINARY);
        if (column == null) {
            return this;
        }
        appendBinary(name, column, ptr, len);
        return this;
    }

    public QwpSchemaBinding boolColumn(CharSequence name, boolean value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "BOOLEAN");
        int targetType = targetType(index, ColumnType.BOOLEAN);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "BOOLEAN", index, targetType);
        if (column == null) {
            return this;
        }
        switch (targetType) {
            case ColumnType.BOOLEAN:
                column.addBoolean(value);
                break;
            case ColumnType.BYTE:
                column.addByte((byte) (value ? 1 : 0));
                break;
            case ColumnType.SHORT:
                column.addShort((short) (value ? 1 : 0));
                break;
            case ColumnType.INT:
                column.addInt(value ? 1 : 0);
                break;
            case ColumnType.LONG:
                column.addLong(value ? 1 : 0);
                break;
            case ColumnType.FLOAT:
                column.addFloat(value ? 1 : 0);
                break;
            case ColumnType.DOUBLE:
                column.addDouble(value ? 1 : 0);
                break;
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                column.addString(value ? "true" : "false");
                break;
            default:
                throw targetTypeConflict(name, "BOOLEAN", targetType, "conversion is not implemented");
        }
        return this;
    }

    public QwpSchemaBinding doubleArray(CharSequence name, double[] values) {
        buffer.requireSchemaBinding(this);
        if (values == null) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer column = targetDoubleArrayColumn(name, 1);
        if (column != null) {
            column.addDoubleArray(values);
        }
        return this;
    }

    public QwpSchemaBinding doubleArray(CharSequence name, double[][] values) {
        buffer.requireSchemaBinding(this);
        if (values == null) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer column = targetDoubleArrayColumn(name, 2);
        if (column != null) {
            column.addDoubleArray(values);
        }
        return this;
    }

    public QwpSchemaBinding doubleArray(CharSequence name, double[][][] values) {
        buffer.requireSchemaBinding(this);
        if (values == null) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer column = targetDoubleArrayColumn(name, 3);
        if (column != null) {
            column.addDoubleArray(values);
        }
        return this;
    }

    public QwpSchemaBinding doubleArray(CharSequence name, DoubleArray array) {
        buffer.requireSchemaBinding(this);
        if (array == null) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "DOUBLE_ARRAY");
        if (existing != null && existing.getSize() > buffer.getRowCount()) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer column = targetDoubleArrayColumn(existing, name, index, array.getDimensionality());
        if (column != null) {
            column.addDoubleArray(array);
        }
        return this;
    }

    public QwpSchemaBinding byteColumn(CharSequence name, byte value) {
        return integerColumn(name, value, "BYTE", ColumnType.BYTE, false);
    }

    public QwpSchemaBinding doubleColumn(CharSequence name, double value) {
        return floatingNumericColumn(name, value, "DOUBLE");
    }

    /** Appends and pins the row's designated timestamp using the schema target precision. */
    public QwpSchemaBinding designatedTimestamp(long value, ChronoUnit unit) {
        buffer.requireSchemaBinding(this);
        int index = schema.getResult() == QwpSchemaProtocol.RESULT_MISSING
                ? -1
                : requireDesignatedTimestamp("TIMESTAMP");
        int targetType = index < 0
                ? (unit == ChronoUnit.NANOS ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO)
                : schema.getColumnType(index);
        // Invalid arguments fail even when a named write already set the timestamp.
        if (unit == null) {
            throw error(INVALID_VALUE, null, "TIMESTAMP", targetType, "timestamp unit is null");
        }
        if (!isSupportedTimestampUnit(unit)) {
            throw unsupported(null, "TIMESTAMP", targetType, "timestamp unit is not supported: " + unit);
        }
        QwpTableBuffer.ColumnBuffer existing = buffer.findColumn("");
        if (isDesignatedTimestampSet(existing)) {
            return this;
        }
        final long converted;
        try {
            converted = targetType == ColumnType.TIMESTAMP_MICRO
                    ? MicrosTimestampDriver.INSTANCE.from(value, unit)
                    : NanosTimestampDriver.INSTANCE.from(value, unit);
        } catch (ArithmeticException e) {
            if (index >= 0) {
                rejectedColumnIndex = index;
            }
            throw error(INVALID_VALUE, null, "TIMESTAMP", targetType, "value is outside target timestamp range");
        }
        appendDesignatedTimestamp(existing, targetType, converted);
        return this;
    }

    /** Appends and pins an Instant as the row's designated timestamp. */
    public QwpSchemaBinding designatedTimestamp(Instant value) {
        buffer.requireSchemaBinding(this);
        int index = schema.getResult() == QwpSchemaProtocol.RESULT_MISSING
                ? -1
                : requireDesignatedTimestamp("TIMESTAMP");
        int targetType = index < 0
                ? ColumnType.TIMESTAMP_MICRO
                : schema.getColumnType(index);
        // An invalid argument fails even when a named write already set the timestamp.
        if (value == null) {
            throw error(INVALID_VALUE, null, "TIMESTAMP", targetType, "timestamp value is null");
        }
        QwpTableBuffer.ColumnBuffer existing = buffer.findColumn("");
        if (isDesignatedTimestampSet(existing)) {
            return this;
        }
        final long converted;
        try {
            converted = targetType == ColumnType.TIMESTAMP_MICRO
                    ? instantTimestamp(value, 1_000_000L, value.getNano() / 1_000L)
                    : instantTimestamp(value, 1_000_000_000L, value.getNano());
        } catch (ArithmeticException e) {
            if (index >= 0) {
                rejectedColumnIndex = index;
            }
            throw error(INVALID_VALUE, null, "TIMESTAMP", targetType, "value is outside target timestamp range");
        }
        appendDesignatedTimestamp(existing, targetType, converted);
        return this;
    }

    public QwpSchemaBinding floatColumn(CharSequence name, float value) {
        return floatingNumericColumn(name, value, "FLOAT");
    }

    public QwpSchemaBinding geoHashColumn(CharSequence name, long bits, int precisionBits) {
        buffer.requireSchemaBinding(this);
        if (precisionBits < 1 || precisionBits > 60) {
            throw error(INVALID_VALUE, name, "GEOHASH", null,
                    "invalid GEOHASH precision: " + precisionBits + " (must be 1-60)");
        }
        int sourceType = ColumnType.getGeoHashTypeWithBits(precisionBits);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "GEOHASH");
        int targetType = targetType(index, sourceType);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "GEOHASH", index, targetType);
        if (column == null) {
            return this;
        }
        long value = bits & ((1L << precisionBits) - 1L);
        if (!ColumnType.isArray(targetType) && ColumnType.isGeoHash(targetType)) {
            int targetBits = ColumnType.getGeoHashBits(targetType);
            if (targetBits != precisionBits) {
                throw targetTypeConflict(name, "GEOHASH", targetType,
                        "GEOHASH precision mismatch [sourceBits=" + precisionBits + ", targetBits=" + targetBits + ']');
            }
            if (index < 0) {
                int inferredBits = column.getGeoHashPrecision();
                if (inferredBits != -1 && inferredBits != precisionBits) {
                    throw unsupported(name, "GEOHASH", targetType,
                            "GEOHASH precision mismatch [sourceBits=" + precisionBits
                                    + ", inferredBits=" + inferredBits + ']');
                }
            }
            column.addGeoHash(value, precisionBits);
        } else if (targetType == ColumnType.STRING || targetType == ColumnType.VARCHAR) {
            column.addString(formatGeoHash(value, precisionBits));
        } else {
            throw targetTypeConflict(name, "GEOHASH", targetType, "conversion is not implemented");
        }
        return this;
    }

    public QwpSchemaBinding geoHashColumn(CharSequence name, CharSequence value) {
        buffer.requireSchemaBinding(this);
        if (value == null) {
            throw error(INVALID_VALUE, name, "GEOHASH", null,
                    "GEOHASH string cannot be null; omit the setter to write NULL");
        }
        int length = value.length();
        if (length == 0) {
            throw error(INVALID_VALUE, name, "GEOHASH", null, "GEOHASH string cannot be empty");
        }
        if (length > 12) {
            throw error(INVALID_VALUE, name, "GEOHASH", null,
                    "GEOHASH string exceeds 12 characters: " + length);
        }
        final long bits;
        try {
            bits = Numbers.parseGeoHashBase32(value, 0, length);
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "GEOHASH", null, "invalid GEOHASH string");
        }
        return geoHashColumn(name, bits, length * 5);
    }

    public QwpSchemaBinding intColumn(CharSequence name, int value) {
        return integerColumn(name, value, "INT", ColumnType.INT, value == Integer.MIN_VALUE);
    }

    public QwpSchemaBinding ipv4Column(CharSequence name, int address) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "IPv4");
        int targetType = targetType(index, ColumnType.IPv4);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "IPv4", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType != ColumnType.IPv4
                && targetType != ColumnType.STRING
                && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "IPv4", targetType, "conversion is not implemented");
        }
        if (address == Numbers.IPv4_NULL) {
            column.addNull();
        } else if (targetType == ColumnType.IPv4) {
            column.addIPv4(address);
        } else {
            column.addString(formatIPv4(address));
        }
        return this;
    }

    public QwpSchemaBinding ipv4Column(CharSequence name, CharSequence address) {
        buffer.requireSchemaBinding(this);
        if (address == null) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "IPv4");
        int targetType = targetType(index, ColumnType.IPv4);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "IPv4", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType != ColumnType.IPv4
                && targetType != ColumnType.STRING
                && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "IPv4", targetType, "conversion is not implemented");
        }
        if (Chars.equalsIgnoreCase("null", address) || Chars.equals("0.0.0.0", address)) {
            throw error(INVALID_VALUE, name, "IPv4", targetType,
                    "NULL sentinel inputs are rejected; pass a null reference or omit the setter");
        }
        final int packed;
        try {
            packed = Numbers.parseIPv4(address);
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "IPv4", targetType, "invalid IPv4 address");
        }
        if (packed == Numbers.IPv4_NULL) {
            column.addNull();
        } else if (targetType == ColumnType.IPv4) {
            column.addIPv4(packed);
        } else {
            column.addString(formatIPv4(packed));
        }
        return this;
    }

    // Mirrors integerColumn() with LONG constants. Delegating to it measured about
    // 4% slower per row in QwpSchemaBindingBenchmark.schemaRow: the JIT does not
    // inline the shared body, so the constants become runtime arguments.
    public QwpSchemaBinding longColumn(CharSequence name, long value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "LONG");
        int targetType = targetType(index, ColumnType.LONG);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "LONG", index, targetType);
        if (column == null) {
            return this;
        }
        if (!isNumericTarget(targetType)
                && !isTextTarget(targetType)
                && !ColumnType.isDecimal(targetType)
                && targetType != ColumnType.DATE
                && targetType != ColumnType.TIMESTAMP_MICRO
                && targetType != ColumnType.TIMESTAMP_NANO) {
            throw targetTypeConflict(name, "LONG", targetType, "conversion is not implemented");
        }
        if (ColumnType.isDecimal(targetType)) {
            appendIntegerDecimal(column, name, value, "LONG", targetType, value == Long.MIN_VALUE);
            return this;
        }
        if (value == Long.MIN_VALUE) {
            column.addNull();
            return this;
        }
        switch (targetType) {
            case ColumnType.BYTE:
                if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                    throw invalidRange(name, "LONG", targetType);
                }
                column.addByte((byte) value);
                break;
            case ColumnType.SHORT:
                if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
                    throw invalidRange(name, "LONG", targetType);
                }
                column.addShort((short) value);
                break;
            case ColumnType.INT:
                if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
                    throw invalidRange(name, "LONG", targetType);
                }
                column.addInt((int) value);
                break;
            case ColumnType.LONG:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP_MICRO:
            case ColumnType.TIMESTAMP_NANO:
                column.addLong(value);
                break;
            case ColumnType.FLOAT:
                column.addFloat((float) value);
                break;
            case ColumnType.DOUBLE:
                column.addDouble((double) value);
                break;
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                column.addString(formatLong(value));
                break;
            case ColumnType.SYMBOL:
                appendSymbolTarget(column, formatLong(value));
                break;
            default:
                throw targetTypeConflict(name, "LONG", targetType, "conversion is not implemented");
        }
        return this;
    }

    public QwpSchemaBinding long256Column(CharSequence name, long l0, long l1, long l2, long l3) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "LONG256");
        int targetType = targetType(index, ColumnType.LONG256);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "LONG256", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType != ColumnType.LONG256
                && targetType != ColumnType.STRING
                && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "LONG256", targetType, "conversion is not implemented");
        }
        if (l0 == Long.MIN_VALUE && l1 == Long.MIN_VALUE
                && l2 == Long.MIN_VALUE && l3 == Long.MIN_VALUE) {
            column.addNull();
        } else if (targetType == ColumnType.LONG256) {
            column.addLong256(l0, l1, l2, l3);
        } else {
            column.addString(formatLong256(l0, l1, l2, l3));
        }
        return this;
    }

    public QwpSchemaBinding shortColumn(CharSequence name, short value) {
        return integerColumn(name, value, "SHORT", ColumnType.SHORT, false);
    }

    public QwpSchemaBinding stringColumn(CharSequence name, CharSequence value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "STRING");
        int targetType = targetType(index, ColumnType.VARCHAR);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "STRING", index, targetType);
        if (column == null) {
            return this;
        }
        if (!ColumnType.isArray(targetType) && ColumnType.isGeoHash(targetType)) {
            int precision = ColumnType.getGeoHashBits(targetType);
            if (value == null || value.length() == 0) {
                column.addNull();
            } else {
                appendStringGeoHash(column, name, value, precision, targetType);
            }
            return this;
        }
        if (ColumnType.isDecimal(targetType)) {
            int targetPrecision = ColumnType.getDecimalPrecision(targetType);
            int targetScale = ColumnType.getDecimalScale(targetType);
            if (value == null) {
                column.addSchemaDecimalNull(targetScale);
                return this;
            }
            try {
                if (!column.addSchemaStringDecimal(value, targetPrecision, targetScale)) {
                    throw error(INVALID_VALUE, name, "STRING", targetType, "decimal value exceeds target precision");
                }
            } catch (NumericException e) {
                throw error(INVALID_VALUE, name, "STRING", targetType, "invalid decimal text");
            }
            return this;
        }
        if (value == null) {
            column.addNull();
        } else {
            switch (targetType) {
                case ColumnType.BYTE:
                case ColumnType.SHORT:
                case ColumnType.INT:
                case ColumnType.LONG:
                case ColumnType.FLOAT:
                case ColumnType.DOUBLE:
                    appendStringNumeric(column, name, value, targetType);
                    break;
                case ColumnType.BOOLEAN:
                    if (value.length() == 1 && value.charAt(0) == '1') {
                        column.addBoolean(true);
                    } else if (value.length() == 1 && value.charAt(0) == '0') {
                        column.addBoolean(false);
                    } else if (Chars.equalsLowerCaseAscii(value, "true")) {
                        column.addBoolean(true);
                    } else if (Chars.equalsLowerCaseAscii(value, "false")) {
                        column.addBoolean(false);
                    } else {
                        throw error(INVALID_VALUE, name, "STRING", targetType, "invalid BOOLEAN text");
                    }
                    break;
                case ColumnType.STRING:
                case ColumnType.VARCHAR:
                    column.addString(value);
                    break;
                case ColumnType.SYMBOL:
                    appendSymbolTarget(column, value);
                    break;
                case ColumnType.BINARY:
                    column.addString(value);
                    break;
                case ColumnType.CHAR:
                    column.addShort((short) stringToChar(value));
                    break;
                case ColumnType.DATE:
                    appendStringDate(column, name, value, targetType);
                    break;
                case ColumnType.TIMESTAMP_MICRO:
                case ColumnType.TIMESTAMP_NANO:
                    appendStringTimestamp(column, name, value, targetType);
                    break;
                case ColumnType.IPv4:
                    appendStringIPv4(column, name, value);
                    break;
                case ColumnType.UUID:
                    long lo;
                    long hi;
                    try {
                        checkUuid(value);
                        lo = parseUuidLo(value);
                        hi = parseUuidHi(value);
                    } catch (NumericException e) {
                        throw error(INVALID_VALUE, name, "STRING", targetType, "invalid UUID text");
                    }
                    column.addUuid(hi, lo);
                    break;
                case ColumnType.LONG256:
                    appendStringLong256(column, name, value);
                    break;
                default:
                    throw targetTypeConflict(name, "STRING", targetType, "conversion is not implemented");
            }
        }
        return this;
    }

    public QwpSchemaBinding charColumn(CharSequence name, char value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "CHAR");
        int targetType = targetType(index, ColumnType.CHAR);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "CHAR", index, targetType);
        if (column == null) {
            return this;
        }
        switch (targetType) {
            case ColumnType.CHAR:
                column.addShort((short) value);
                break;
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                if (Character.isSurrogate(value)) {
                    throw error(INVALID_VALUE, name, "CHAR", targetType, "surrogate cannot be converted to text");
                }
                StringSink sink = charTextSink;
                if (sink == null) {
                    charTextSink = sink = new StringSink(1);
                } else {
                    sink.clear();
                }
                sink.put(value);
                column.addString(sink);
                break;
            default:
                throw targetTypeConflict(name, "CHAR", targetType, "conversion is not implemented");
        }
        return this;
    }

    public QwpSchemaBinding symbol(CharSequence name, CharSequence value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "SYMBOL");
        int targetType = targetType(index, ColumnType.SYMBOL);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "SYMBOL", index, targetType, true);
        if (column == null) {
            return this;
        }
        switch (targetType) {
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                column.addString(value);
                break;
            case ColumnType.SYMBOL:
                appendSymbolTarget(column, value);
                break;
            default:
                throw targetTypeConflict(name, "SYMBOL", targetType, "conversion is not implemented");
        }
        return this;
    }

    /**
     * Appends a timestamp supplied in an explicitly supported fixed-duration unit to a TIMESTAMP,
     * TIMESTAMP_NS, STRING or VARCHAR schema target; a named write to the designated timestamp
     * column encodes into the unnamed designated timestamp column. Text targets normalize through
     * checked microseconds and use the server's UTC millisecond presentation. Conversion fails on
     * overflow; nanos converted to micros truncate toward zero. The caller retains the class-level
     * row-cancellation and uncommitted-column rollback responsibility on failure.
     */
    public QwpSchemaBinding timestampColumn(CharSequence name, long value, ChronoUnit unit) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "TIMESTAMP");
        int targetType = targetType(index,
                unit == ChronoUnit.NANOS ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "TIMESTAMP", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType != ColumnType.TIMESTAMP_MICRO
                && targetType != ColumnType.TIMESTAMP_NANO
                && targetType != ColumnType.STRING
                && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "TIMESTAMP", targetType, "conversion is not implemented");
        }
        if (unit == null) {
            throw error(INVALID_VALUE, name, "TIMESTAMP", targetType, "timestamp unit is null");
        }
        if (!isSupportedTimestampUnit(unit)) {
            throw unsupported(name, "TIMESTAMP", targetType, "timestamp unit is not supported: " + unit);
        }
        final long converted;
        try {
            converted = targetType == ColumnType.TIMESTAMP_NANO
                    ? NanosTimestampDriver.INSTANCE.from(value, unit)
                    : MicrosTimestampDriver.INSTANCE.from(value, unit);
        } catch (ArithmeticException e) {
            throw error(INVALID_VALUE, name, "TIMESTAMP", targetType, "value is outside target timestamp range");
        }
        if (targetType == ColumnType.STRING || targetType == ColumnType.VARCHAR) {
            appendTimestampText(column, converted);
        } else {
            column.addLong(converted);
        }
        return this;
    }

    /**
     * Appends an Instant to a TIMESTAMP, TIMESTAMP_NS, STRING or VARCHAR schema target; a named
     * write to the designated timestamp column encodes into the unnamed designated timestamp
     * column. Timestamp targets preserve their precision; text targets normalize through checked
     * microseconds and use the server's UTC millisecond presentation. Final values outside the
     * selected signed-long range are rejected. The caller retains the class-level rollback
     * responsibility on failure.
     */
    public QwpSchemaBinding timestampColumn(CharSequence name, Instant value) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "TIMESTAMP");
        int targetType = targetType(index, ColumnType.TIMESTAMP_MICRO);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "TIMESTAMP", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType != ColumnType.TIMESTAMP_MICRO
                && targetType != ColumnType.TIMESTAMP_NANO
                && targetType != ColumnType.STRING
                && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "TIMESTAMP", targetType, "conversion is not implemented");
        }
        if (value == null) {
            throw error(INVALID_VALUE, name, "TIMESTAMP", targetType, "timestamp value is null");
        }
        final long converted;
        try {
            converted = targetType == ColumnType.TIMESTAMP_NANO
                    ? instantTimestamp(value, 1_000_000_000L, value.getNano())
                    : instantTimestamp(value, 1_000_000L, value.getNano() / 1_000L);
        } catch (ArithmeticException e) {
            throw error(INVALID_VALUE, name, "TIMESTAMP", targetType, "value is outside target timestamp range");
        }
        if (targetType == ColumnType.STRING || targetType == ColumnType.VARCHAR) {
            appendTimestampText(column, converted);
        } else {
            column.addLong(converted);
        }
        return this;
    }

    public QwpSchemaBinding uuidColumn(CharSequence name, long lo, long hi) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "UUID");
        int targetType = targetType(index, ColumnType.UUID);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "UUID", index, targetType);
        if (column == null) {
            return this;
        }
        if (targetType == ColumnType.UUID) {
            column.addUuid(hi, lo);
            return this;
        }
        if (targetType != ColumnType.STRING && targetType != ColumnType.VARCHAR) {
            throw targetTypeConflict(name, "UUID", targetType, "conversion is not implemented");
        }
        if (lo == Long.MIN_VALUE && hi == Long.MIN_VALUE) {
            column.addNull();
        } else {
            column.addString(formatUuid(lo, hi));
        }
        return this;
    }

    /** Rejects an effective input family whose schema-mode conversion is not implemented. */
    public QwpSchemaBinding unsupportedColumn(CharSequence name, String inputType) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, inputType);
        if (existing != null && existing.getSize() > buffer.getRowCount()) {
            return this;
        }
        int targetType = index >= 0 ? schema.getColumnType(index) : -1;
        throw unsupported(name, inputType, targetType, "input conversion is not implemented");
    }

    private static void appendSymbolTarget(QwpTableBuffer.ColumnBuffer column, CharSequence value) {
        if (column.getType() == QwpConstants.TYPE_SYMBOL) {
            column.addSymbol(value);
        } else {
            column.addString(value);
        }
    }

    private static void checkUuid(CharSequence value) throws NumericException {
        if (value.length() != UUID_LENGTH
                || value.charAt(FIRST_DASH) != '-'
                || value.charAt(SECOND_DASH) != '-'
                || value.charAt(THIRD_DASH) != '-'
                || value.charAt(FOURTH_DASH) != '-') {
            throw NumericException.instance();
        }
    }

    private static long parseUuidHi(CharSequence value) throws NumericException {
        return (Numbers.parseHexLong(value, 0, FIRST_DASH) << 32)
                | (Numbers.parseHexLong(value, FIRST_DASH + 1, SECOND_DASH) << 16)
                | Numbers.parseHexLong(value, SECOND_DASH + 1, THIRD_DASH);
    }

    private static long parseUuidLo(CharSequence value) throws NumericException {
        return (Numbers.parseHexLong(value, THIRD_DASH + 1, FOURTH_DASH) << 48)
                | Numbers.parseHexLong(value, FOURTH_DASH + 1, UUID_LENGTH);
    }

    public int getTableId() {
        return schema.getTableId();
    }

    public long getMetadataVersion() {
        return schema.getMetadataVersion();
    }

    /**
     * Clears the rejected-column index that {@link #getRejectedColumnIndex()}
     * reports, once the caller has acted on it.
     */
    public void clearRejectedColumnIndex() {
        rejectedColumnIndex = -1;
    }

    public String getColumnName(int columnIndex) {
        return schema.getColumnName(columnIndex);
    }

    /**
     * Returns the schema column index that rejected the last value, or
     * {@code -1} when the failure did not target a known column.
     */
    public int getRejectedColumnIndex() {
        return rejectedColumnIndex;
    }

    /**
     * Reports whether {@code columnIndex} in this snapshot still exists in
     * {@code latest} with the same column type and extension-parameter flag.
     */
    public boolean isColumnUnchangedIn(QwpSchemaResponse latest, int columnIndex) {
        if (latest.getResult() != QwpSchemaProtocol.RESULT_KNOWN) {
            return false;
        }
        if (latest.getTableId() == schema.getTableId()
                && latest.getMetadataVersion() == schema.getMetadataVersion()) {
            return true;
        }
        int newIndex = latest.getColumnIndex(schema.getColumnName(columnIndex));
        return newIndex >= 0
                && latest.getColumnType(newIndex) == schema.getColumnType(columnIndex)
                && latest.hasColumnExtensionParameters(newIndex) == schema.hasColumnExtensionParameters(columnIndex);
    }

    private LineSenderSchemaException error(
            LineSenderSchemaException.Reason reason,
            CharSequence column,
            CharSequence inputType,
            Integer targetType,
            String detail
    ) {
        // An invalid value may suit the column's type after a change; an input that
        // no column type takes, such as LONG_ARRAY, cannot.
        if (reason == INVALID_VALUE) {
            recordRejectedColumn(column);
        }
        StringSink message = new StringSink();
        message.put("schema row error [reason=").put(reason.name()).put(", table=").putAsPrintable(tableName);
        if (column != null) {
            message.put(", column=").putAsPrintable(column);
        }
        if (inputType != null) {
            message.put(", inputType=").put(inputType);
        }
        if (targetType != null) {
            String typeName = ColumnType.nameOf(targetType);
            message.put(", targetType=").put(typeName);
            if ("unknown".equals(typeName)) {
                message.put('(').put(targetType).put(')');
            }
        }
        message.put(", detail=").put(detail).put(']');
        return new LineSenderSchemaException(reason, tableName, column != null ? column.toString() : null, message);
    }

    // Only a column the snapshot knows records the rejection; an inferred column's
    // type comes from this batch, so a fresh snapshot could not change the outcome.
    private void recordRejectedColumn(CharSequence name) {
        if (name != null) {
            int idx = schema.getColumnIndex(name);
            if (idx >= 0) {
                rejectedColumnIndex = idx;
            }
        }
    }

    private void requireUsableSchema() {
        switch (schema.getResult()) {
            case QwpSchemaProtocol.RESULT_KNOWN:
            case QwpSchemaProtocol.RESULT_MISSING:
                return;
            case QwpSchemaProtocol.RESULT_DENIED:
                throw error(ACCESS_DENIED, null, null, null, "schema access denied");
            case QwpSchemaProtocol.RESULT_UNAVAILABLE:
                throw error(SCHEMA_UNAVAILABLE, null, null, null, "schema is temporarily unavailable");
            case QwpSchemaProtocol.RESULT_TOO_LARGE:
                throw error(UNSUPPORTED_FEATURE, null, null, null, "schema could not be returned within the discovery response limit");
            default:
                throw error(UNSUPPORTED_FEATURE, null, null, null, "unknown schema result");
        }
    }

    /** Claims or creates the column for a name the schema lacks; call after {@link #isInferredWritable}. */
    private QwpTableBuffer.ColumnBuffer claimInferred(
            QwpTableBuffer.ColumnBuffer existing,
            CharSequence name,
            byte wireType
    ) {
        QwpTableBuffer.ColumnBuffer column = existing != null
                ? buffer.claimColumn(existing)
                : buffer.getOrCreateColumn(name, wireType, true);
        column.setSchemaIndex(-1);
        return column;
    }

    // Writes at()'s timestamp. A named write that left NULL in the in-progress row
    // gave no timestamp, so at() replaces that NULL; see isDesignatedTimestampSet().
    private void appendDesignatedTimestamp(QwpTableBuffer.ColumnBuffer existing, int targetType, long timestamp) {
        byte wireType = timestampWireType(null, "TIMESTAMP", targetType);
        if (existing != null) {
            if (existing.getType() != wireType) {
                throw unsupported(null, "TIMESTAMP", -1, "inferred designated timestamp type conflict [inferredType="
                        + QwpConstants.getTypeName(existing.getType()) + ']');
            }
            if (existing.getSize() > buffer.getRowCount()) {
                existing.replaceTrailingNullWithLong(timestamp);
                return;
            }
            buffer.claimColumn(existing).addLong(timestamp);
            return;
        }
        QwpTableBuffer.ColumnBuffer column = buffer.getOrCreateDesignatedTimestampColumn(wireType);
        if (designatedName != null) {
            column.setSchemaIndex(schema.getDesignatedIndex());
        }
        column.addLong(timestamp);
    }

    // Whether a named write already gave the in-progress row a designated timestamp:
    // a value, which wins over at() as an ILP field named like the designated column
    // does. A NULL gives none.
    private boolean isDesignatedTimestampSet(QwpTableBuffer.ColumnBuffer existing) {
        int row = buffer.getRowCount();
        return existing != null && existing.getSize() > row && !existing.isNull(row);
    }

    /**
     * Finds the buffer column for {@code name}, advancing the buffer's
     * sequential cursor. An invalid name never matches, so the caller still
     * rejects it through {@link #targetIndex}.
     */
    private QwpTableBuffer.ColumnBuffer existingColumn(CharSequence name) {
        if (name == null || name.length() == 0) {
            return null;
        }
        QwpTableBuffer.ColumnBuffer column = buffer.findColumn(name);
        if (column == null && designatedName != null && Chars.equalsIgnoreCase(designatedName, name)) {
            // Named writes to the designated timestamp share its unnamed wire column.
            column = buffer.findColumn("");
        }
        return column;
    }

    /**
     * Returns false for a duplicate write to a column the schema lacks, and
     * rejects a write whose wire type conflicts with the inferred column.
     */
    private boolean isInferredWritable(
            QwpTableBuffer.ColumnBuffer existing,
            CharSequence name,
            String inputType,
            byte wireType
    ) {
        if (existing == null) {
            return true;
        }
        if (existing.getSize() > buffer.getRowCount()) {
            return false;
        }
        if (existing.getType() != wireType) {
            throw unsupported(name, inputType, -1, "inferred column type conflict [inferredType="
                    + QwpConstants.getTypeName(existing.getType()) + ']');
        }
        return true;
    }

    private QwpTableBuffer.ColumnBuffer targetColumn(CharSequence name, String inputType, int expectedTargetType) {
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, inputType);
        int targetType = targetType(index, expectedTargetType);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, inputType, index, targetType);
        if (column != null && targetType != expectedTargetType) {
            throw targetTypeConflict(name, inputType, targetType, "conversion is not implemented");
        }
        return column;
    }

    private QwpTableBuffer.ColumnBuffer targetDoubleArrayColumn(CharSequence name, int sourceDimensions) {
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, "DOUBLE_ARRAY");
        return targetDoubleArrayColumn(existing, name, index, sourceDimensions);
    }

    private QwpTableBuffer.ColumnBuffer targetDoubleArrayColumn(
            QwpTableBuffer.ColumnBuffer existing,
            CharSequence name,
            int index,
            int sourceDimensions
    ) {
        int targetType = targetType(index, ColumnType.encodeArrayType(ColumnType.DOUBLE, sourceDimensions));
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, "DOUBLE_ARRAY", index, targetType);
        if (column == null) {
            return null;
        }
        if (!ColumnType.isArray(targetType)
                || ColumnType.decodeArrayElementType(targetType) != ColumnType.DOUBLE) {
            throw targetTypeConflict(name, "DOUBLE_ARRAY", targetType, "conversion is not implemented");
        }
        int targetDimensions = ColumnType.decodeWeakArrayDimensionality(targetType);
        if (targetDimensions < 1
                || targetType != ColumnType.encodeArrayType(ColumnType.DOUBLE, targetDimensions)) {
            throw unsupportedTargetType(name, "DOUBLE_ARRAY", targetType, "invalid target array type");
        }
        if (targetDimensions != sourceDimensions) {
            throw targetTypeConflict(name, "DOUBLE_ARRAY", targetType,
                    "array dimensionality mismatch [sourceDims=" + sourceDimensions
                            + ", targetDims=" + targetDimensions + ']');
        }
        if (index < 0) {
            int inferredDimensions = column.pinInferredArrayDimensionality(sourceDimensions);
            if (inferredDimensions != sourceDimensions) {
                throw unsupported(name, "DOUBLE_ARRAY", targetType,
                        "array dimensionality mismatch [sourceDims=" + sourceDimensions
                                + ", inferredDims=" + inferredDimensions + ']');
            }
        }
        return column;
    }

    /**
     * Returns the column {@code name} writes to for the in-progress row, or
     * {@code null} for a duplicate write. {@code existing} is the buffer's
     * column for {@code name}, found by {@link #existingColumn}.
     */
    private QwpTableBuffer.ColumnBuffer targetColumn(
            QwpTableBuffer.ColumnBuffer existing,
            CharSequence name,
            String inputType,
            int index,
            int targetType
    ) {
        return targetColumn(existing, name, inputType, index, targetType, false);
    }

    private QwpTableBuffer.ColumnBuffer targetColumn(
            QwpTableBuffer.ColumnBuffer existing,
            CharSequence name,
            String inputType,
            int index,
            int targetType,
            boolean isSymbolWire
    ) {
        if (index < 0) {
            final byte wireType = wireType(targetType, isSymbolWire);
            if (!isInferredWritable(existing, name, inputType, wireType)) {
                return null;
            }
            if (wireType == 0) {
                throw unsupportedTargetType(name, inputType, targetType, "conversion is not implemented");
            }
            return claimInferred(existing, name, wireType);
        }
        if (existing != null && existing.isSchemaResolved()) {
            // Every check below depends only on the schema column, and passed
            // when this binding created the column.
            return buffer.claimColumn(existing);
        }
        if (index == schema.getDesignatedIndex()) {
            byte wireType = timestampWireType(name, inputType, targetType);
            if (schema.hasColumnExtensionParameters(index)) {
                throw unsupportedTargetType(name, inputType, targetType, "parameterized target type");
            }
            // existingColumn() resolved the name to the unnamed designated wire column.
            QwpTableBuffer.ColumnBuffer column = existing != null
                    ? buffer.claimColumn(existing)
                    : buffer.getOrCreateDesignatedTimestampColumn(wireType);
            if (column != null) {
                column.setSchemaIndex(index);
            }
            return column;
        }
        final byte wireType = wireType(targetType, isSymbolWire);
        if (wireType == 0) {
            throw unsupportedTargetType(name, inputType, targetType, "conversion is not implemented");
        }
        if (schema.hasColumnExtensionParameters(index)) {
            throw unsupportedTargetType(name, inputType, targetType, "parameterized target type");
        }
        QwpTableBuffer.ColumnBuffer column = buffer.getOrCreateColumn(name, wireType, true);
        if (column != null) {
            column.setSchemaIndex(index);
            if (wireType == QwpConstants.TYPE_GEOHASH) {
                column.lockGeoHashPrecision(ColumnType.getGeoHashBits(targetType));
            }
        }
        return column;
    }

    private byte wireType(int targetType, boolean isSymbolWire) {
        if (ColumnType.isArray(targetType)) {
            int dimensions = ColumnType.decodeWeakArrayDimensionality(targetType);
            return dimensions >= 1
                    && ColumnType.decodeArrayElementType(targetType) == ColumnType.DOUBLE
                    && targetType == ColumnType.encodeArrayType(ColumnType.DOUBLE, dimensions)
                    ? QwpConstants.TYPE_DOUBLE_ARRAY
                    : 0;
        }
        if (ColumnType.isGeoHash(targetType)) {
            int bits = ColumnType.getGeoHashBits(targetType);
            return bits >= 1 && bits <= 60 && targetType == ColumnType.getGeoHashTypeWithBits(bits)
                    ? QwpConstants.TYPE_GEOHASH
                    : 0;
        }
        if (ColumnType.isDecimal(targetType)) {
            int precision = ColumnType.getDecimalPrecision(targetType);
            int scale = ColumnType.getDecimalScale(targetType);
            if (precision < 1 || precision > Decimals.MAX_PRECISION || scale > precision
                    || targetType != ColumnType.getDecimalType(precision, scale)) {
                return 0;
            }
            switch (ColumnType.tagOf(targetType)) {
                case ColumnType.DECIMAL8:
                case ColumnType.DECIMAL16:
                case ColumnType.DECIMAL32:
                case ColumnType.DECIMAL64:
                    return QwpConstants.TYPE_DECIMAL64;
                case ColumnType.DECIMAL128:
                    return QwpConstants.TYPE_DECIMAL128;
                case ColumnType.DECIMAL256:
                    return QwpConstants.TYPE_DECIMAL256;
                default:
                    return 0;
            }
        }
        switch (targetType) {
            case ColumnType.BOOLEAN:
                return QwpConstants.TYPE_BOOLEAN;
            case ColumnType.BYTE:
                return QwpConstants.TYPE_BYTE;
            case ColumnType.SHORT:
                return QwpConstants.TYPE_SHORT;
            case ColumnType.CHAR:
                return QwpConstants.TYPE_CHAR;
            case ColumnType.INT:
                return QwpConstants.TYPE_INT;
            case ColumnType.LONG:
                return QwpConstants.TYPE_LONG;
            case ColumnType.DATE:
                return QwpConstants.TYPE_DATE;
            case ColumnType.FLOAT:
                return QwpConstants.TYPE_FLOAT;
            case ColumnType.DOUBLE:
                return QwpConstants.TYPE_DOUBLE;
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                return QwpConstants.TYPE_VARCHAR;
            case ColumnType.SYMBOL:
                return isSymbolWire ? QwpConstants.TYPE_SYMBOL : QwpConstants.TYPE_VARCHAR;
            case ColumnType.UUID:
                return QwpConstants.TYPE_UUID;
            case ColumnType.LONG256:
                return QwpConstants.TYPE_LONG256;
            case ColumnType.IPv4:
                return QwpConstants.TYPE_IPv4;
            case ColumnType.BINARY:
                return QwpConstants.TYPE_BINARY;
            case ColumnType.TIMESTAMP_MICRO:
                return QwpConstants.TYPE_TIMESTAMP;
            case ColumnType.TIMESTAMP_NANO:
                return QwpConstants.TYPE_TIMESTAMP_NANOS;
            default:
                return 0;
        }
    }

    private void appendBinary(
            CharSequence name,
            QwpTableBuffer.ColumnBuffer column,
            long ptr,
            long len
    ) {
        if (len < 0) {
            throw error(INVALID_VALUE, name, "BINARY", (int) ColumnType.BINARY, "binary length must be non-negative");
        }
        if (len > Integer.MAX_VALUE) {
            throw error(INVALID_VALUE, name, "BINARY", (int) ColumnType.BINARY, "binary length exceeds the supported maximum");
        }
        if (len > 0 && ptr == 0) {
            throw error(INVALID_VALUE, name, "BINARY", (int) ColumnType.BINARY, "binary pointer cannot be zero for a non-empty value");
        }
        column.addBinary(ptr, len);
    }

    private QwpSchemaBinding decimalColumn(CharSequence name, Decimal value, String inputType, byte inferredWireType) {
        buffer.requireSchemaBinding(this);
        if (value == null || value.isNull()) {
            return this;
        }
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, inputType);
        if (index < 0) {
            if (!isInferredWritable(existing, name, inputType, inferredWireType)) {
                return this;
            }
            appendInferredDecimal(claimInferred(existing, name, inferredWireType), name, value, inputType);
            return this;
        }
        int targetType = targetType(index, ColumnType.DECIMAL256);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, inputType, index, targetType);
        if (column == null) {
            return this;
        }
        return appendDecimal(column, name, value, inputType, targetType);
    }

    private void appendInferredDecimal(
            QwpTableBuffer.ColumnBuffer inferred,
            CharSequence name,
            Decimal value,
            String inputType
    ) {
        try {
            if (value instanceof Decimal64) {
                inferred.addDecimal64((Decimal64) value);
            } else if (value instanceof Decimal128) {
                inferred.addDecimal128((Decimal128) value);
            } else {
                inferred.addDecimal256((Decimal256) value);
            }
        } catch (LineSenderException e) {
            throw error(INVALID_VALUE, name, inputType, null, e.getMessage());
        }
    }

    private QwpSchemaBinding appendDecimal(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            Decimal value,
            String inputType,
            int targetType
    ) {
        if (!ColumnType.isDecimal(targetType)) {
            return decimalNonDecimalColumn(column, name, value, inputType, targetType);
        }
        int targetPrecision = ColumnType.getDecimalPrecision(targetType);
        int targetScale = ColumnType.getDecimalScale(targetType);
        try {
            if (!column.addSchemaDecimal(value, targetPrecision, targetScale)) {
                throw error(INVALID_VALUE, name, inputType, targetType, "decimal value exceeds target precision");
            }
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, inputType, targetType, "decimal value cannot be rescaled exactly");
        }
        return this;
    }

    private QwpSchemaBinding decimalNonDecimalColumn(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            Decimal value,
            String inputType,
            int targetType
    ) {
        if (targetType == ColumnType.STRING || targetType == ColumnType.VARCHAR) {
            Decimal256 decimal = decimalTextScratch;
            if (decimal == null) {
                decimalTextScratch = decimal = new Decimal256();
            }
            value.toDecimal256(decimal);
            decimal.setScale(decimal.getScale() & 0xff);
            StringSink sink = numericTextSink;
            if (sink == null) {
                numericTextSink = sink = new StringSink(80);
            } else {
                sink.clear();
            }
            decimal.toSink(sink);
            column.addString(sink);
            return this;
        }
        throw targetTypeConflict(name, inputType, targetType, "conversion is not implemented");
    }

    private LineSenderSchemaException invalidRange(CharSequence name, String inputType, int targetType) {
        final String detail;
        switch (targetType) {
            case ColumnType.BYTE:
                detail = "value is outside target type range [-128, 127]";
                break;
            case ColumnType.SHORT:
                detail = "value is outside target type range [-32768, 32767]";
                break;
            case ColumnType.INT:
                detail = "value is outside target type range [-2147483648, 2147483647]";
                break;
            default:
                throw new AssertionError("unexpected range targetType: " + targetType);
        }
        return error(INVALID_VALUE, name, inputType, targetType, detail);
    }

    private void parseDecimalText(CharSequence name, CharSequence value, Decimal256 scratch, int targetType) {
        try {
            scratch.ofString(value);
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "DECIMAL256", targetType, "invalid decimal text");
        }
    }

    private QwpSchemaBinding integerColumn(
            CharSequence name,
            long value,
            String inputType,
            int inferredType,
            boolean sourceNull
    ) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, inputType);
        int targetType = targetType(index, inferredType);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, inputType, index, targetType);
        if (column == null) {
            return this;
        }
        if (!isNumericTarget(targetType)
                && !isTextTarget(targetType)
                && !ColumnType.isDecimal(targetType)
                && !(inferredType == ColumnType.INT && targetType == ColumnType.IPv4)
                && targetType != ColumnType.DATE
                && targetType != ColumnType.TIMESTAMP_MICRO
                && targetType != ColumnType.TIMESTAMP_NANO) {
            throw targetTypeConflict(name, inputType, targetType, "conversion is not implemented");
        }
        if (ColumnType.isDecimal(targetType)) {
            appendIntegerDecimal(column, name, value, inputType, targetType, sourceNull);
            return this;
        }
        if (sourceNull) {
            column.addNull();
            return this;
        }
        switch (targetType) {
            case ColumnType.BYTE:
                if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                    throw invalidRange(name, inputType, targetType);
                }
                column.addByte((byte) value);
                break;
            case ColumnType.SHORT:
                if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
                    throw invalidRange(name, inputType, targetType);
                }
                column.addShort((short) value);
                break;
            case ColumnType.INT:
                column.addInt((int) value);
                break;
            case ColumnType.IPv4:
                if (value == Numbers.IPv4_NULL) {
                    column.addNull();
                } else {
                    column.addIPv4((int) value);
                }
                break;
            case ColumnType.LONG:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP_MICRO:
            case ColumnType.TIMESTAMP_NANO:
                column.addLong(value);
                break;
            case ColumnType.FLOAT:
                column.addFloat((float) value);
                break;
            case ColumnType.DOUBLE:
                column.addDouble((double) value);
                break;
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                column.addString(formatLong(value));
                break;
            case ColumnType.SYMBOL:
                appendSymbolTarget(column, formatLong(value));
                break;
            default:
                throw new AssertionError("unsupported integer target");
        }
        return this;
    }

    private void appendIntegerDecimal(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            long value,
            String inputType,
            int targetType,
            boolean sourceNull
    ) {
        int targetPrecision = ColumnType.getDecimalPrecision(targetType);
        int targetScale = ColumnType.getDecimalScale(targetType);
        if (sourceNull) {
            column.addSchemaDecimalNull(targetScale);
            return;
        }
        try {
            if (!column.addSchemaLongDecimal(value, targetPrecision, targetScale)) {
                throw error(INVALID_VALUE, name, inputType, targetType, "decimal value exceeds target precision");
            }
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, inputType, targetType, "decimal value cannot be rescaled exactly");
        }
    }

    private CharSequence formatLong(long value) {
        StringSink sink = numericTextSink;
        if (sink == null) {
            numericTextSink = sink = new StringSink(20);
        } else {
            sink.clear();
        }
        Numbers.append(sink, value, false);
        return sink;
    }

    private CharSequence formatLong256(long l0, long l1, long l2, long l3) {
        StringSink sink = numericTextSink;
        if (sink == null) {
            numericTextSink = sink = new StringSink(66);
        } else {
            sink.clear();
        }
        sink.putAscii("0x");
        if (l3 != 0) {
            Numbers.appendHex(sink, l3, false);
            Numbers.appendHex(sink, l2, true);
            Numbers.appendHex(sink, l1, true);
            Numbers.appendHex(sink, l0, true);
        } else if (l2 != 0) {
            Numbers.appendHex(sink, l2, false);
            Numbers.appendHex(sink, l1, true);
            Numbers.appendHex(sink, l0, true);
        } else if (l1 != 0) {
            Numbers.appendHex(sink, l1, false);
            Numbers.appendHex(sink, l0, true);
        } else {
            Numbers.appendHex(sink, l0, false);
        }
        return sink;
    }

    private CharSequence formatGeoHash(long value, int precisionBits) {
        StringSink sink = numericTextSink;
        if (sink == null) {
            numericTextSink = sink = new StringSink(60);
        } else {
            sink.clear();
        }
        for (int bit = precisionBits - 1; bit >= 0; bit--) {
            sink.putAscii(((value >>> bit) & 1) == 0 ? '0' : '1');
        }
        return sink;
    }

    private CharSequence formatIPv4(int value) {
        StringSink sink = numericTextSink;
        if (sink == null) {
            numericTextSink = sink = new StringSink(15);
        } else {
            sink.clear();
        }
        Numbers.append(sink, (value >>> 24) & 0xff);
        sink.put('.');
        Numbers.append(sink, (value >>> 16) & 0xff);
        sink.put('.');
        Numbers.append(sink, (value >>> 8) & 0xff);
        sink.put('.');
        Numbers.append(sink, value & 0xff);
        return sink;
    }

    private CharSequence formatFloating(double value) {
        StringSink sink = floatingTextSink;
        if (sink == null) {
            floatingTextSink = sink = new StringSink(24);
        } else {
            sink.clear();
        }
        Numbers.append(sink, value);
        return sink;
    }

    private CharSequence formatUuid(long lo, long hi) {
        StringSink sink = uuidTextSink;
        if (sink == null) {
            uuidTextSink = sink = new StringSink(UUID_LENGTH);
        } else {
            sink.clear();
        }
        appendUuidHex(sink, hi >>> 32, 8);
        sink.put('-');
        appendUuidHex(sink, hi >>> 16, 4);
        sink.put('-');
        appendUuidHex(sink, hi, 4);
        sink.put('-');
        appendUuidHex(sink, lo >>> 48, 4);
        sink.put('-');
        appendUuidHex(sink, lo, 12);
        return sink;
    }

    private static void appendUuidHex(StringSink sink, long value, int digits) {
        for (int shift = (digits - 1) * 4; shift >= 0; shift -= 4) {
            int nibble = (int) ((value >>> shift) & 0xf);
            sink.put((char) (nibble < 10 ? '0' + nibble : 'a' + nibble - 10));
        }
    }

    private LineSenderSchemaException invalidNumericText(CharSequence name, int targetType) {
        return error(INVALID_VALUE, name, "STRING", targetType, "invalid numeric text");
    }

    private void appendStringNumeric(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value,
            int targetType
    ) {
        try {
            switch (targetType) {
                case ColumnType.BYTE:
                    int parsed = Numbers.parseInt(value);
                    if (parsed < Byte.MIN_VALUE || parsed > Byte.MAX_VALUE) {
                        throw NumericException.instance();
                    }
                    column.addByte((byte) parsed);
                    break;
                case ColumnType.SHORT:
                    column.addShort(parseSchemaShort(value));
                    break;
                case ColumnType.INT:
                    column.addInt(Numbers.parseInt(value));
                    break;
                case ColumnType.LONG:
                    column.addLong(parseSchemaLong(value));
                    break;
                case ColumnType.FLOAT:
                    column.addFloat(parseSchemaFloat(value));
                    break;
                case ColumnType.DOUBLE:
                    column.addDouble(parseSchemaDouble(value));
                    break;
                default:
                    throw new AssertionError("unsupported numeric target");
            }
        } catch (NumericException e) {
            throw invalidNumericText(name, targetType);
        }
    }

    private void appendStringIPv4(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value
    ) {
        int packed = parseStrictIPv4(value);
        if (packed == Numbers.IPv4_NULL) {
            throw error(INVALID_VALUE, name, "STRING", (int) ColumnType.IPv4, "invalid IPv4 text");
        }
        column.addIPv4(packed);
    }

    private void appendStringLong256(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value
    ) {
        int length = value.length();
        if (length < 4 || length > 66 || (length & 1) != 0
                || value.charAt(0) != '0' || value.charAt(1) != 'x') {
            throw error(INVALID_VALUE, name, "STRING", (int) ColumnType.LONG256, "invalid LONG256 text");
        }
        try {
            int hi = length;
            int lo = Math.max(2, hi - 16);
            long l0 = Numbers.parseHexLong(value, lo, hi);
            hi = lo;
            lo = Math.max(2, hi - 16);
            long l1 = hi > 2 ? Numbers.parseHexLong(value, lo, hi) : 0;
            hi = lo;
            lo = Math.max(2, hi - 16);
            long l2 = hi > 2 ? Numbers.parseHexLong(value, lo, hi) : 0;
            hi = lo;
            long l3 = hi > 2 ? Numbers.parseHexLong(value, 2, hi) : 0;
            if (l0 == Long.MIN_VALUE && l1 == Long.MIN_VALUE
                    && l2 == Long.MIN_VALUE && l3 == Long.MIN_VALUE) {
                throw NumericException.instance();
            }
            column.addLong256(l0, l1, l2, l3);
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "STRING", (int) ColumnType.LONG256, "invalid LONG256 text");
        }
    }

    private void appendStringGeoHash(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value,
            int precision,
            int targetType
    ) {
        int chars = Math.min(value.length(), 12);
        if (chars * 5 < precision) {
            throw error(INVALID_VALUE, name, "STRING", targetType, "invalid GEOHASH text");
        }
        try {
            long hash = Numbers.parseGeoHashBase32(value, 0, chars);
            column.addGeoHash(hash >>> (chars * 5 - precision), precision);
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "STRING", targetType, "invalid GEOHASH text");
        }
    }

    private void appendStringDate(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value,
            int targetType
    ) {
        try {
            long millis = QwpSchemaTimestampParser.parseDate(value);
            if (millis == Long.MIN_VALUE) {
                column.addNull();
            } else {
                column.addLong(millis);
            }
        } catch (QwpSchemaTimestampParser.UnsupportedZoneException e) {
            throw error(INVALID_VALUE, name, "STRING", targetType,
                    "invalid DATE text; a time zone must be Z, UTC, GMT or a numeric offset");
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "STRING", targetType, "invalid DATE text");
        }
    }

    private void appendStringTimestamp(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            CharSequence value,
            int targetType
    ) {
        try {
            long micros = QwpSchemaTimestampParser.parse(value);
            if (targetType == ColumnType.TIMESTAMP_NANO) {
                if (micros > Long.MAX_VALUE / 1000 || micros < Long.MIN_VALUE / 1000) {
                    throw NumericException.instance();
                }
                column.addLong(micros * 1000);
            } else {
                column.addLong(micros);
            }
        } catch (QwpSchemaTimestampParser.UnsupportedZoneException e) {
            throw error(INVALID_VALUE, name, "STRING", targetType,
                    "invalid timestamp text; a time zone must be Z, UTC, GMT or a numeric offset");
        } catch (NumericException e) {
            throw error(INVALID_VALUE, name, "STRING", targetType, "invalid timestamp text");
        }
    }

    private void appendTimestampText(QwpTableBuffer.ColumnBuffer column, long micros) {
        Utf8StringSink sink = timestampTextSink;
        if (sink == null) {
            timestampTextSink = sink = new Utf8StringSink(32);
        } else {
            sink.clear();
        }
        QwpSchemaTimestampFormatter.appendDateTime(sink, micros);
        column.addString(sink.asAsciiCharSequence());
    }

    private static double parseSchemaDouble(CharSequence value) throws NumericException {
        int length = oppositeFloatingSuffixLength(value, 'f');
        return length < 0
                ? Numbers.parseDouble(value)
                : FastDoubleParser.parseDouble(value, 0, length, true);
    }

    private static float parseSchemaFloat(CharSequence value) throws NumericException {
        int length = oppositeFloatingSuffixLength(value, 'd');
        return length < 0
                ? FastFloatParser.parseFloat(value, true)
                : FastFloatParser.parseFloat(value, 0, length, true);
    }

    private static int oppositeFloatingSuffixLength(CharSequence value, char suffix) {
        int index = value.length() - 1;
        while (index >= 0 && value.charAt(index) <= ' ') {
            index--;
        }
        if (index <= 0 || (value.charAt(index) | 32) != suffix) {
            return -1;
        }
        char preceding = value.charAt(index - 1);
        return (preceding >= '0' && preceding <= '9') || preceding == '.' ? index : -1;
    }

    private static long parseSchemaLong(CharSequence value) throws NumericException {
        int length = value.length();
        if (length == 0) {
            throw NumericException.instance();
        }
        boolean negative = value.charAt(0) == '-';
        int index = negative ? 1 : 0;
        if (index == length) {
            throw NumericException.instance();
        }
        long limit = negative ? Long.MIN_VALUE : -Long.MAX_VALUE;
        long multiplyLimit = limit / 10;
        long result = 0;
        int digitCount = 0;
        for (; index < length; index++) {
            char c = value.charAt(index);
            if (c == '_' || c == 0x7f) {
                if (digitCount == 0) {
                    throw NumericException.instance();
                }
                digitCount = 0;
            } else if (c == 'L' || c == 'l') {
                if (digitCount == 0 || index + 1 != length) {
                    throw NumericException.instance();
                }
            } else {
                if (c < '0' || c > '9') {
                    throw NumericException.instance();
                }
                int digit = c - '0';
                if (result < multiplyLimit) {
                    throw NumericException.instance();
                }
                result *= 10;
                if (result < limit + digit) {
                    throw NumericException.instance();
                }
                result -= digit;
                digitCount++;
            }
        }
        if (digitCount == 0) {
            throw NumericException.instance();
        }
        return negative ? result : -result;
    }

    private static short parseSchemaShort(CharSequence value) throws NumericException {
        int length = value.length();
        int index = length > 0 && value.charAt(0) == '-' ? 1 : 0;
        if (index == length) {
            throw NumericException.instance();
        }
        for (; index < length; index++) {
            char c = value.charAt(index);
            if (c < '0' || c > '9') {
                throw NumericException.instance();
            }
        }
        int parsed = Numbers.parseInt(value);
        if (parsed < Short.MIN_VALUE || parsed > Short.MAX_VALUE) {
            throw NumericException.instance();
        }
        return (short) parsed;
    }

    private static int parseStrictIPv4(CharSequence value) {
        int len = value.length();
        if (len < 7 || len > 15) {
            return Numbers.IPv4_NULL;
        }
        int ipv4 = 0;
        int octet = 0;
        int digits = 0;
        int dots = 0;
        for (int i = 0; i < len; i++) {
            char c = value.charAt(i);
            if (c >= '0' && c <= '9') {
                if (digits == 3) {
                    return Numbers.IPv4_NULL;
                }
                octet = octet * 10 + (c - '0');
                if (octet > 255) {
                    return Numbers.IPv4_NULL;
                }
                digits++;
            } else if (c == '.') {
                if (digits == 0 || dots == 3) {
                    return Numbers.IPv4_NULL;
                }
                ipv4 = (ipv4 << 8) | octet;
                octet = 0;
                digits = 0;
                dots++;
            } else {
                return Numbers.IPv4_NULL;
            }
        }
        if (digits == 0 || dots != 3) {
            return Numbers.IPv4_NULL;
        }
        return (ipv4 << 8) | octet;
    }

    private QwpSchemaBinding floatingNumericColumn(CharSequence name, double value, String inputType) {
        buffer.requireSchemaBinding(this);
        QwpTableBuffer.ColumnBuffer existing = existingColumn(name);
        int index = targetIndex(existing, name, inputType);
        int targetType = targetType(index,
                "FLOAT".equals(inputType) ? ColumnType.FLOAT : ColumnType.DOUBLE);
        QwpTableBuffer.ColumnBuffer column = targetColumn(existing, name, inputType, index, targetType);
        if (column == null) {
            return this;
        }
        if (!isNumericTarget(targetType)) {
            return floatingNonNumericColumn(column, name, value, inputType, targetType);
        }
        if (Double.isNaN(value)) {
            column.addNull();
            return this;
        }
        switch (targetType) {
            case ColumnType.BYTE:
                requireWholeInRange(name, inputType, targetType, value, Byte.MIN_VALUE, Byte.MAX_VALUE);
                column.addByte((byte) value);
                break;
            case ColumnType.SHORT:
                requireWholeInRange(name, inputType, targetType, value, Short.MIN_VALUE, Short.MAX_VALUE);
                column.addShort((short) value);
                break;
            case ColumnType.INT:
                requireWholeInRange(name, inputType, targetType, value, Integer.MIN_VALUE, Integer.MAX_VALUE);
                column.addInt((int) value);
                break;
            case ColumnType.LONG:
                if (!Double.isFinite(value) || value != Math.rint(value) || value < -0x1.0p63 || value >= 0x1.0p63) {
                    throw error(INVALID_VALUE, name, inputType, targetType, "value cannot be represented exactly by target integer type");
                }
                column.addLong((long) value);
                break;
            case ColumnType.FLOAT:
                column.addFloat((float) value);
                break;
            case ColumnType.DOUBLE:
                column.addDouble(value);
                break;
        }
        return this;
    }

    private QwpSchemaBinding floatingNonNumericColumn(
            QwpTableBuffer.ColumnBuffer column,
            CharSequence name,
            double value,
            String inputType,
            int targetType
    ) {
        if (ColumnType.isDecimal(targetType)) {
            int targetPrecision = ColumnType.getDecimalPrecision(targetType);
            int targetScale = ColumnType.getDecimalScale(targetType);
            if (!Double.isFinite(value)) {
                column.addSchemaDecimalNull(targetScale);
                return this;
            }
            try {
                if (!column.addSchemaStringDecimal(formatFloating(value), targetPrecision, targetScale)) {
                    throw error(INVALID_VALUE, name, inputType, targetType, "decimal value exceeds target precision");
                }
            } catch (NumericException e) {
                throw error(INVALID_VALUE, name, inputType, targetType,
                        "floating value cannot be represented exactly by target decimal precision and scale");
            }
            return this;
        }
        if (!isTextTarget(targetType)) {
            throw targetTypeConflict(name, inputType, targetType, "conversion is not implemented");
        }
        if (Double.isNaN(value)) {
            column.addNull();
            return this;
        }
        switch (targetType) {
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
                column.addString(formatFloating(value));
                break;
            case ColumnType.SYMBOL:
                appendSymbolTarget(column, formatFloating(value));
                break;
            default:
                throw targetTypeConflict(name, inputType, targetType, "conversion is not implemented");
        }
        return this;
    }

    private void requireWholeInRange(
            CharSequence name,
            String inputType,
            int targetType,
            double value,
            double min,
            double max
    ) {
        if (!Double.isFinite(value) || value != Math.rint(value) || value < min || value > max) {
            throw error(INVALID_VALUE, name, inputType, targetType, "value cannot be represented exactly by target integer type");
        }
    }

    private static boolean isNumericTarget(int targetType) {
        return targetType == ColumnType.BYTE
                || targetType == ColumnType.SHORT
                || targetType == ColumnType.INT
                || targetType == ColumnType.LONG
                || targetType == ColumnType.FLOAT
                || targetType == ColumnType.DOUBLE;
    }

    private static boolean isTextTarget(int targetType) {
        return targetType == ColumnType.STRING
                || targetType == ColumnType.VARCHAR
                || targetType == ColumnType.SYMBOL;
    }

    private static boolean isSupportedTimestampUnit(ChronoUnit unit) {
        return unit == ChronoUnit.NANOS
                || unit == ChronoUnit.MICROS
                || unit == ChronoUnit.MILLIS
                || unit == ChronoUnit.SECONDS
                || unit == ChronoUnit.MINUTES
                || unit == ChronoUnit.HOURS
                || unit == ChronoUnit.DAYS;
    }

    // Matches client UTF-8 replacement followed by the server's first-BMP decoder:
    // supplementary code points become NUL and malformed surrogates become '?'.
    private static char stringToChar(CharSequence value) {
        if (value.length() == 0) {
            return 0;
        }
        char first = value.charAt(0);
        if (Character.isHighSurrogate(first)) {
            return value.length() > 1 && Character.isLowSurrogate(value.charAt(1)) ? 0 : '?';
        }
        return Character.isLowSurrogate(first) ? '?' : first;
    }

    private static long instantTimestamp(Instant instant, long unitsPerSecond, long fraction) {
        long seconds = instant.getEpochSecond();
        if (seconds < 0) {
            // Keep both terms non-positive so an intermediate underflow also means the final sum is out of range.
            return Math.addExact(Math.multiplyExact(seconds + 1, unitsPerSecond), fraction - unitsPerSecond);
        }
        return Math.addExact(Math.multiplyExact(seconds, unitsPerSecond), fraction);
    }

    private int requireDesignatedTimestamp(String inputType) {
        int index = schema.getDesignatedIndex();
        if (index < 0) {
            throw unsupported(null, inputType, -1, "target table has no designated timestamp");
        }
        int targetType = schema.getColumnType(index);
        if (targetType != ColumnType.TIMESTAMP_MICRO && targetType != ColumnType.TIMESTAMP_NANO) {
            rejectedColumnIndex = index;
            throw unsupported(null, inputType, targetType, "designated timestamp conversion is not implemented");
        }
        if (schema.hasColumnExtensionParameters(index)) {
            rejectedColumnIndex = index;
            throw unsupported(null, inputType, targetType, "parameterized target type");
        }
        return index;
    }

    private byte timestampWireType(CharSequence name, String inputType, int targetType) {
        if (targetType == ColumnType.TIMESTAMP_MICRO) {
            return QwpConstants.TYPE_TIMESTAMP;
        }
        if (targetType == ColumnType.TIMESTAMP_NANO) {
            return QwpConstants.TYPE_TIMESTAMP_NANOS;
        }
        throw unsupportedTargetType(name, inputType, targetType, "designated timestamp conversion is not implemented");
    }

    /**
     * Returns the schema index of {@code name}, or -1 when the schema lacks it.
     * A column this binding already resolved answers without re-validating or
     * re-hashing the name: it can only match a name equal to its own valid one.
     */
    private int targetIndex(QwpTableBuffer.ColumnBuffer existing, CharSequence name, String inputType) {
        if (existing != null && existing.isSchemaResolved()) {
            return existing.getSchemaIndex();
        }
        if (name == null || !TableUtils.isValidColumnName(name, QwpSchemaProtocol.MAX_NAME_UTF16_LENGTH)) {
            throw error(INVALID_VALUE, name, inputType, null, "invalid column name");
        }
        return schema.getColumnIndex(name);
    }

    private int targetType(int index, int inferredType) {
        return index >= 0 ? schema.getColumnType(index) : inferredType;
    }

    // Rejects an input whose type cannot go into the snapshot's column type.
    private LineSenderSchemaException targetTypeConflict(
            CharSequence name,
            String inputType,
            int targetType,
            String detail
    ) {
        return error(INVALID_VALUE, name, inputType, targetType, detail);
    }

    // Rejects a target column type the client does not support, while still
    // recording the column so a later ALTER to a supported type signals SCHEMA_CHANGED.
    private LineSenderSchemaException unsupportedTargetType(
            CharSequence name,
            String inputType,
            int targetType,
            String detail
    ) {
        recordRejectedColumn(name);
        return unsupported(name, inputType, targetType, detail);
    }

    private LineSenderSchemaException unsupported(CharSequence name, String inputType, int targetType, String detail) {
        return error(UNSUPPORTED_FEATURE, name, inputType, targetType, detail);
    }
}
