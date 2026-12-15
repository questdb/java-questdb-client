/*+*****************************************************************************
 * Copyright (c) 2014-2019 Appsicle
 * Copyright (c) 2019-2026 QuestDB
 * Licensed under the Apache License, Version 2.0
 *******************************************************************************/
package io.questdb.client.test.cutlass.qwp.protocol;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.DecimalParser;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.Rnd;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.test.std.NumbersDoubleToDecimalTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.assertReason;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.binding;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.column;
import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

public class QwpSchemaBindingFloatingDecimalTest {
    private static final String CORPUS = "/io/questdb/client/cutlass/qwp/floating-to-decimal.tsv";
    private static final String HEADER = "# case_id\tsource_type\tinput_bits_hex\ttarget_type\t"
            + "target_precision\ttarget_scale\toutcome\texpected_ll_hex\texpected_lh_hex\t"
            + "expected_hl_hex\texpected_hh_hex\texpected_sql";

    @Test
    public void testAddSchemaDoubleDecimalMisuseLeavesColumnUnchanged() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpTableBuffer.ColumnBuffer intCol = buffer.getOrCreateColumn("i", QwpConstants.TYPE_INT, true);
                Assert.assertThrows(IllegalStateException.class, () -> intCol.addSchemaDoubleDecimal(1.0, 5, 2));
                Assert.assertEquals(0, intCol.getSize());

                QwpTableBuffer.ColumnBuffer d64 = buffer.getOrCreateColumn("d64", QwpConstants.TYPE_DECIMAL64, true);
                Assert.assertThrows(NumericException.class, () -> d64.addSchemaDoubleDecimal(1.0, 19, 0));
                Assert.assertThrows(NumericException.class, () -> d64.addSchemaDoubleDecimal(Double.NaN, 18, 6));
                Assert.assertThrows(NumericException.class, () -> d64.addSchemaDoubleDecimal(Double.POSITIVE_INFINITY, 18, 6));
                Assert.assertEquals(0, d64.getSize());
                Assert.assertEquals(0, d64.getValueCount());

                QwpTableBuffer.ColumnBuffer d128 = buffer.getOrCreateColumn("d128", QwpConstants.TYPE_DECIMAL128, true);
                Assert.assertThrows(NumericException.class, () -> d128.addSchemaDoubleDecimal(1.0, 39, 0));
                Assert.assertEquals(0, d128.getSize());
                Assert.assertEquals(0, d128.getValueCount());

                QwpTableBuffer.ColumnBuffer d256 = buffer.getOrCreateColumn("d256", QwpConstants.TYPE_DECIMAL256, true);
                Assert.assertThrows(NumericException.class, () -> d256.addSchemaDoubleDecimal(1.0, 77, 0));
                Assert.assertEquals(0, d256.getSize());
                Assert.assertEquals(0, d256.getValueCount());
            }
        });
    }

    @Test
    public void testBindingDifferentialMatchesTextOracleAcrossDecimalTypes() throws Exception {
        assertMemoryLeak(() -> {
            final long seed0 = 0x1357_9BDF_2468L;
            final long seed1 = 0x2468_ACE0_1357L;
            final Rnd rnd = new Rnd(seed0, seed1);
            final int[][] targets = {
                    {2, 1},    // DECIMAL8
                    {4, 2},    // DECIMAL16
                    {9, 3},    // DECIMAL32
                    {18, 6},   // DECIMAL64
                    {38, 10},  // DECIMAL128
                    {76, 20},  // DECIMAL256
            };
            final StringSink textSink = new StringSink(32);
            final Decimal256 ref = new Decimal256();
            final int samplesPerCell = 200;

            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder()) {
                for (int[] ps : targets) {
                    int precision = ps[0];
                    int scale = ps[1];
                    for (int gen = 0; gen < NumbersDoubleToDecimalTest.DOUBLE_GENERATOR_COUNT; gen++) {
                        assertBindingDifferential(encoder, rnd, seed0, seed1, gen, precision, scale, samplesPerCell, textSink, ref);
                    }
                }
            }
        });
    }

    @Test
    public void testCorpusUsesExactTargetDecimalWire() throws Exception {
        assertMemoryLeak(() -> {
            InputStream stream = QwpSchemaBindingFloatingDecimalTest.class.getResourceAsStream(CORPUS);
            Assert.assertNotNull(CORPUS, stream);
            boolean[][] sourceTargets = new boolean[2][6];
            int count = 0;
            try (BufferedReader lines = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                Assert.assertEquals(HEADER, lines.readLine());
                String line;
                while ((line = lines.readLine()) != null) {
                    String[] fields = line.split("\t", -1);
                    Assert.assertEquals(line, 12, fields.length);
                    Vector vector = new Vector(fields);
                    sourceTargets[vector.sourceIndex()][targetIndex(vector.targetType)] = true;
                    assertVector(vector);
                    count++;
                }
            }
            Assert.assertEquals(60, count);
            for (int source = 0; source < sourceTargets.length; source++) {
                for (int target = 0; target < sourceTargets[source].length; target++) {
                    Assert.assertTrue("missing source/target pair " + source + '/' + target,
                            sourceTargets[source][target]);
                }
            }
        });
    }

    @Test
    public void testDuplicateNullRollbackAndOmissionLifecycle() throws Exception {
        assertMemoryLeak(() -> {
            int target = ColumnType.getDecimalType(3, 1);
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer,
                        column("value", target), column("only_b", target));

                // Duplicate suppression precedes both an invalid conversion and null normalization.
                binding.floatColumn("value", 1.0f)
                        .doubleColumn("value", 1.25)
                        .doubleColumn("value", Double.NEGATIVE_INFINITY);
                buffer.nextRow();

                // A null first value also wins over a later invalid duplicate.
                binding.doubleColumn("value", Double.longBitsToDouble(0x7ff8000000000042L))
                        .floatColumn("value", 1.25f);
                buffer.nextRow();

                // Row B must disappear without disturbing completed A or following C.
                binding.doubleColumn("only_b", 2.0);
                assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> binding.doubleColumn("value", 1.25));
                buffer.cancelCurrentRow();
                buffer.rollbackUncommittedColumns();

                binding.floatColumn("value", -2.5f);
                buffer.nextRow();
                buffer.nextRow();

                int size = encoder.encode(buffer);
                QwpTestWireReader reader = tableReader(encoder, size, QwpConstants.TYPE_DECIMAL64, 4);
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(0x0a, reader.u8());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(10, reader.i64());
                Assert.assertEquals(-25, reader.i64());
                Assert.assertEquals(size, reader.position());

                buffer.reset();
                buffer.nextRow();
                int resetSize = encoder.encode(buffer);
                QwpTestWireReader reset = tableReader(encoder, resetSize, QwpConstants.TYPE_DECIMAL64, 1);
                Assert.assertEquals(1, reset.u8());
                Assert.assertEquals(1, reset.u8());
                Assert.assertEquals(1, reset.u8());
                Assert.assertEquals(resetSize, reset.position());
            }
        });
    }

    private static void assertBindingDifferential(
            QwpWebSocketEncoder encoder,
            Rnd rnd,
            long seed0,
            long seed1,
            int gen,
            int precision,
            int scale,
            int samplesPerCell,
            StringSink textSink,
            Decimal256 ref
    ) {
        int colType = ColumnType.getDecimalType(precision, scale);
        byte expectedWireType = precision <= 18 ? QwpConstants.TYPE_DECIMAL64
                : precision <= 38 ? QwpConstants.TYPE_DECIMAL128 : QwpConstants.TYPE_DECIMAL256;
        int limbCount = precision <= 18 ? 1 : precision <= 38 ? 2 : 4;

        try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
            QwpSchemaBinding binding = binding(buffer, column("value", colType));
            long[] expectedLl = new long[samplesPerCell];
            long[] expectedLh = new long[samplesPerCell];
            long[] expectedHl = new long[samplesPerCell];
            long[] expectedHh = new long[samplesPerCell];
            boolean[] expectedNull = new boolean[samplesPerCell];
            int accepted = 0;

            for (int i = 0; i < samplesPerCell; i++) {
                double v = NumbersDoubleToDecimalTest.generateDouble(rnd, gen, scale, true);
                boolean isFloat = gen == 6;
                float fv = (float) v;
                double effective = isFloat ? (double) fv : v;

                boolean refNull = !Double.isFinite(effective);
                boolean refOk = refNull || parseTextOracle(effective, precision, scale, textSink, ref);

                boolean actualOk;
                try {
                    if (isFloat) {
                        binding.floatColumn("value", fv);
                    } else {
                        binding.doubleColumn("value", v);
                    }
                    buffer.nextRow();
                    actualOk = true;
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                    buffer.cancelCurrentRow();
                    buffer.rollbackUncommittedColumns();
                    actualOk = false;
                }

                Assert.assertEquals(
                        "seed=(" + seed0 + "," + seed1 + ") gen=" + gen
                                + " p=" + precision + " s=" + scale + " v=" + effective,
                        refOk,
                        actualOk
                );
                if (actualOk) {
                    expectedNull[accepted] = refNull;
                    if (!refNull) {
                        expectedLl[accepted] = ref.getLl();
                        expectedLh[accepted] = ref.getLh();
                        expectedHl[accepted] = ref.getHl();
                        expectedHh[accepted] = ref.getHh();
                    }
                    accepted++;
                }
            }

            if (accepted > 0) {
                assertEncodedDecimalColumn(
                        encoder,
                        buffer,
                        expectedWireType,
                        scale,
                        limbCount,
                        accepted,
                        expectedNull,
                        expectedLl,
                        expectedLh,
                        expectedHl,
                        expectedHh
                );
            }
        }
    }

    private static void assertEncodedDecimalColumn(
            QwpWebSocketEncoder encoder,
            QwpTableBuffer buffer,
            byte expectedWireType,
            int scale,
            int limbCount,
            int accepted,
            boolean[] expectedNull,
            long[] expectedLl,
            long[] expectedLh,
            long[] expectedHl,
            long[] expectedHh
    ) {
        int size = encoder.encode(buffer);
        QwpTestWireReader reader = tableReader(encoder, size, expectedWireType, accepted);
        int hasNullBitmap = reader.u8();
        boolean anyNull = false;
        for (int r = 0; r < accepted; r++) {
            if (expectedNull[r]) {
                anyNull = true;
                break;
            }
        }
        Assert.assertEquals(anyNull ? 1 : 0, hasNullBitmap);
        if (hasNullBitmap == 1) {
            int bitmapBytes = (accepted + 7) >>> 3;
            byte[] bitmap = new byte[bitmapBytes];
            for (int b = 0; b < bitmapBytes; b++) {
                bitmap[b] = (byte) reader.u8();
            }
            for (int r = 0; r < accepted; r++) {
                boolean isNull = ((bitmap[r >>> 3] >>> (r & 7)) & 1) != 0;
                Assert.assertEquals(expectedNull[r], isNull);
            }
        }
        Assert.assertEquals(scale, reader.u8());
        for (int r = 0; r < accepted; r++) {
            if (expectedNull[r]) {
                continue;
            }
            Assert.assertEquals(expectedLl[r], reader.i64());
            if (limbCount >= 2) {
                Assert.assertEquals(expectedLh[r], reader.i64());
            }
            if (limbCount == 4) {
                Assert.assertEquals(expectedHl[r], reader.i64());
                Assert.assertEquals(expectedHh[r], reader.i64());
            }
        }
        Assert.assertEquals(size, reader.position());
    }

    private static void assertInvalid(Vector vector) throws Exception {
        try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
            QwpSchemaBinding binding = binding(buffer,
                    column("value", ColumnType.getDecimalType(vector.targetPrecision, vector.targetScale)));
            LineSenderSchemaException error = Assert.assertThrows(LineSenderSchemaException.class,
                    () -> vector.append(binding, "value"));
            Assert.assertEquals(vector.caseId, LineSenderSchemaException.Reason.INVALID_VALUE, error.getReason());
            Assert.assertFalse(vector.caseId, error.isRetryable());
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("column=value"));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("inputType=" + vector.sourceType));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("targetType=DECIMAL"));
            buffer.cancelCurrentRow();
            buffer.rollbackUncommittedColumns();
            Assert.assertEquals(vector.caseId, 0, buffer.getColumnCount());
        }
    }

    private static void assertVector(Vector vector) throws Exception {
        try {
            if (vector.invalid()) {
                assertInvalid(vector);
                return;
            }
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer,
                        column("value", ColumnType.getDecimalType(vector.targetPrecision, vector.targetScale)));
                vector.append(binding, "value");
                buffer.nextRow();
                int size = encoder.encode(buffer);
                QwpTestWireReader reader = tableReader(encoder, size, wireType(vector.targetType), 1);
                if (vector.isNull()) {
                    Assert.assertEquals(vector.caseId, 1, reader.u8());
                    Assert.assertEquals(vector.caseId, 1, reader.u8());
                    Assert.assertEquals(vector.caseId, vector.targetScale, reader.u8());
                } else {
                    Assert.assertEquals(vector.caseId, 0, reader.u8());
                    Assert.assertEquals(vector.caseId, vector.targetScale, reader.u8());
                    for (int i = 0, n = wireLongCount(vector.targetType); i < n; i++) {
                        Assert.assertEquals(vector.caseId, vector.expectedLimbs[i], reader.i64());
                    }
                }
                Assert.assertEquals(vector.caseId, size, reader.position());
            }
        } catch (AssertionError e) {
            throw new AssertionError("case_id=" + vector.caseId + ": " + e.getMessage(), e);
        }
    }

    private static long parseHex(String value) {
        Assert.assertNotEquals("-", value);
        return Long.parseUnsignedLong(value, 16);
    }

    private static boolean parseTextOracle(double value, int precision, int scale, StringSink sink, Decimal256 ref) {
        sink.clear();
        Numbers.append(sink, value);
        try {
            DecimalParser.parse(ref, sink, 0, sink.length(), precision, scale, false, false);
            return true;
        } catch (NumericException e) {
            return false;
        }
    }

    private static QwpTestWireReader tableReader(QwpWebSocketEncoder encoder, int size, byte wireType, int rows) {
        QwpTestWireReader reader = new QwpTestWireReader(encoder.getBuffer().getBufferPtr(), size);
        reader.skip(QwpConstants.HEADER_SIZE);
        Assert.assertEquals("t", reader.string());
        Assert.assertEquals(rows, reader.varint());
        Assert.assertEquals(1, reader.varint());
        Assert.assertEquals("value", reader.string());
        Assert.assertEquals(wireType, reader.u8());
        return reader;
    }

    private static int targetIndex(String target) {
        switch (target) {
            case "DECIMAL8":
                return 0;
            case "DECIMAL16":
                return 1;
            case "DECIMAL32":
                return 2;
            case "DECIMAL64":
                return 3;
            case "DECIMAL128":
                return 4;
            default:
                return 5;
        }
    }

    private static byte wireType(String target) {
        if ("DECIMAL128".equals(target)) {
            return QwpConstants.TYPE_DECIMAL128;
        }
        if ("DECIMAL256".equals(target)) {
            return QwpConstants.TYPE_DECIMAL256;
        }
        return QwpConstants.TYPE_DECIMAL64;
    }

    private static int wireLongCount(String target) {
        if ("DECIMAL128".equals(target)) {
            return 2;
        }
        if ("DECIMAL256".equals(target)) {
            return 4;
        }
        return 1;
    }

    private static final class Vector {
        private final String caseId;
        private final long[] expectedLimbs = new long[4];
        private final long inputBits;
        private final String outcome;
        private final String sourceType;
        private final int targetPrecision;
        private final int targetScale;
        private final String targetType;

        private Vector(String[] fields) {
            caseId = fields[0];
            sourceType = fields[1];
            Assert.assertTrue(sourceType.equals("FLOAT") || sourceType.equals("DOUBLE"));
            inputBits = Long.parseUnsignedLong(fields[2], 16);
            Assert.assertEquals(sourceType.equals("FLOAT") ? 8 : 16, fields[2].length());
            targetType = fields[3];
            targetPrecision = Integer.parseInt(fields[4]);
            targetScale = Integer.parseInt(fields[5]);
            outcome = fields[6];
            Assert.assertTrue(outcome.equals("VALUE") || outcome.equals("INVALID") || outcome.equals("NULL"));
            Assert.assertEquals(expectedTargetType(targetPrecision), targetType);
            int limbs = outcome.equals("VALUE") ? wireLongCount(targetType) : 0;
            for (int i = 0; i < limbs; i++) {
                expectedLimbs[i] = parseHex(fields[7 + i]);
            }
            for (int i = limbs; i < 4; i++) {
                Assert.assertEquals("-", fields[7 + i]);
            }
            if (outcome.equals("NULL")) {
                Assert.assertEquals("NULL", fields[11]);
            } else if (outcome.equals("INVALID")) {
                Assert.assertEquals("-", fields[11]);
            } else {
                Assert.assertFalse(fields[11].isEmpty());
                Assert.assertNotEquals("-", fields[11]);
            }
        }

        private void append(QwpSchemaBinding binding, String column) {
            if ("FLOAT".equals(sourceType)) {
                binding.floatColumn(column, Float.intBitsToFloat((int) inputBits));
            } else {
                binding.doubleColumn(column, Double.longBitsToDouble(inputBits));
            }
        }

        private boolean invalid() {
            return outcome.equals("INVALID");
        }

        private boolean isNull() {
            return outcome.equals("NULL");
        }

        private int sourceIndex() {
            return "FLOAT".equals(sourceType) ? 0 : 1;
        }

        private static String expectedTargetType(int precision) {
            if (precision <= 2) {
                return "DECIMAL8";
            }
            if (precision <= 4) {
                return "DECIMAL16";
            }
            if (precision <= 9) {
                return "DECIMAL32";
            }
            if (precision <= 18) {
                return "DECIMAL64";
            }
            if (precision <= 38) {
                return "DECIMAL128";
            }
            return "DECIMAL256";
        }
    }
}
