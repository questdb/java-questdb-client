/*+*****************************************************************************
 * Copyright (c) 2014-2019 Appsicle
 * Copyright (c) 2019-2026 QuestDB
 * Licensed under the Apache License, Version 2.0
 ******************************************************************************/
package io.questdb.client.test.cutlass.qwp.protocol;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.assertReason;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.binding;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.column;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.missing;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.tableHeader;
import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

public class QwpSchemaBindingStringTimestampTest {
    private static final String CORPUS = "/io/questdb/client/cutlass/qwp/string-to-timestamp.tsv";

    @Test
    public void testCorpusUsesExactTargetUnitWire() throws Exception {
        assertMemoryLeak(() -> {
            InputStream stream = QwpSchemaBindingStringTimestampTest.class.getResourceAsStream(CORPUS);
            Assert.assertNotNull(CORPUS, stream);
            int count = 0;
            try (BufferedReader lines = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                Assert.assertEquals("case_id\ttarget\tinput_kind\tinput\toutcome\texpected_raw\tfeature", lines.readLine());
                String line;
                while ((line = lines.readLine()) != null) {
                    if (line.isEmpty() || line.charAt(0) == '#') {
                        continue;
                    }
                    String[] fields = line.split("\t", -1);
                    Assert.assertEquals(line, 7, fields.length);
                    Assert.assertTrue(line, "VALID".equals(fields[4]) || "NULL".equals(fields[4]) || "INVALID".equals(fields[4]));
                    int target = targetType(fields[1]);
                    byte wireType = wireType(fields[1]);
                    CharSequence value = input(fields[2], fields[3]);
                    try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                         QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                        QwpSchemaBinding binding = binding(buffer, -1, column("value", target));
                        if ("INVALID".equals(fields[4])) {
                            assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                                    () -> binding.stringColumn("value", value));
                            Assert.assertEquals(0, buffer.getRowCount());
                            count++;
                            continue;
                        }
                        binding.stringColumn("value", value);
                        buffer.nextRow();
                        int size = encoder.encode(buffer);
                        QwpTestWireReader reader = tableReader(encoder, size, 1, "value", wireType);
                        if ("NULL".equals(fields[4])) {
                            Assert.assertEquals(1, reader.u8());
                            Assert.assertEquals(1, reader.u8());
                            Assert.assertEquals(0, reader.u8());
                        } else {
                            Assert.assertEquals(0, reader.u8());
                            Assert.assertEquals(0, reader.u8());
                            Assert.assertEquals(Long.parseLong(fields[5]), reader.i64());
                        }
                        Assert.assertEquals(size, reader.position());
                    } catch (AssertionError e) {
                        throw new AssertionError("case_id=" + fields[0] + ": " + e.getMessage(), e);
                    }
                    count++;
                }
            }
            Assert.assertEquals(118, count);
        });
    }

    @Test
    public void testNullDuplicateOmissionRollbackAndReset() throws Exception {
        assertMemoryLeak(() -> {
            for (int target : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
                byte wireType = target == ColumnType.TIMESTAMP_MICRO
                        ? QwpConstants.TYPE_TIMESTAMP
                        : QwpConstants.TYPE_TIMESTAMP_NANOS;
                try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                    QwpSchemaBinding binding = binding(buffer, -1, column("value", target));
                    binding.stringColumn("value", null).binaryColumn("value", new byte[]{1});
                    buffer.nextRow();
                    binding.stringColumn("value", "1970-01-01T00:00:00.000001Z");
                    buffer.nextRow();
                    buffer.nextRow();
                    int size = encoder.encode(buffer);
                    QwpTestWireReader reader = tableReader(encoder, size, 3, "value", wireType);
                    Assert.assertEquals(1, reader.u8());
                    Assert.assertEquals(5, reader.u8());
                    Assert.assertEquals(0, reader.u8());
                    Assert.assertEquals(target == ColumnType.TIMESTAMP_MICRO ? 1 : 1000, reader.i64());
                    Assert.assertEquals(size, reader.position());

                    buffer.reset();
                    binding.stringColumn("value", "1969-12-31T23:59:59.999999Z");
                    buffer.nextRow();
                    int resetSize = encoder.encode(buffer);
                    QwpTestWireReader reset = tableReader(encoder, resetSize, 1, "value", wireType);
                    Assert.assertEquals(0, reset.u8());
                    Assert.assertEquals(0, reset.u8());
                    Assert.assertEquals(target == ColumnType.TIMESTAMP_MICRO ? -1 : -1000, reset.i64());
                    Assert.assertEquals(resetSize, reset.position());
                }
            }

            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer, -1,
                        column("a", ColumnType.TIMESTAMP_MICRO),
                        column("bad", ColumnType.UUID),
                        column("c", ColumnType.TIMESTAMP_NANO));
                binding.stringColumn("a", "1969-12-31T23:59:59.999999Z");
                buffer.nextRow();
                binding.stringColumn("a", "1970-01-01T00:00:00.000002Z");
                assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> binding.stringColumn("bad", "not-a-uuid"));
                buffer.cancelCurrentRow();
                buffer.rollbackUncommittedColumns();
                binding.stringColumn("c", "1970-01-01T00:00:00.000004Z");
                buffer.nextRow();
                int size = encoder.encode(buffer);
                QwpTestWireReader reader = tableHeader(encoder, size, 2, 2);
                Assert.assertEquals("a", reader.string());
                Assert.assertEquals(QwpConstants.TYPE_TIMESTAMP, reader.u8());
                Assert.assertEquals("c", reader.string());
                Assert.assertEquals(QwpConstants.TYPE_TIMESTAMP_NANOS, reader.u8());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(2, reader.u8());
                Assert.assertEquals(0, reader.u8());
                Assert.assertEquals(-1, reader.i64());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(0, reader.u8());
                Assert.assertEquals(4000, reader.i64());
                Assert.assertEquals(size, reader.position());
            }
        });
    }

    @Test
    public void testNativeInferenceAndNamedDesignatedTarget() {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder(); QwpTableBuffer buffer = new QwpTableBuffer("t")) {
            QwpSchemaBinding binding = new QwpSchemaBinding(buffer, missing());
            binding.stringColumn("value", "1970-01-01T00:00:00Z");
            buffer.nextRow();
            int size = encoder.encode(buffer);
            QwpTestWireReader reader = new QwpTestWireReader(encoder.getBuffer().getBufferPtr(), size);
            reader.skip(QwpConstants.HEADER_SIZE);
            Assert.assertEquals("t", reader.string());
            Assert.assertEquals(1, reader.varint());
            Assert.assertEquals(1, reader.varint());
            Assert.assertEquals("value", reader.string());
            Assert.assertEquals(QwpConstants.TYPE_VARCHAR, reader.u8());
            Assert.assertEquals(0, reader.u8());
            Assert.assertEquals(0, reader.i32());
            Assert.assertEquals(20, reader.i32());
            Assert.assertEquals("1970-01-01T00:00:00Z", reader.ascii(20));
            Assert.assertEquals(size, reader.position());
        }
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder(); QwpTableBuffer buffer = new QwpTableBuffer("t")) {
            QwpSchemaBinding binding = binding(buffer, 0, column("ts", ColumnType.TIMESTAMP_MICRO));
            binding.stringColumn("ts", "1970-01-01T00:00:01Z");
            buffer.nextRow();
            binding.stringColumn("ts", null);
            buffer.nextRow();
            assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                    () -> binding.stringColumn("ts", "not-a-timestamp"));
            buffer.cancelCurrentRow();
            buffer.rollbackUncommittedColumns();
            int size = encoder.encode(buffer);
            QwpTestWireReader reader = tableReader(encoder, size, 2, "", QwpConstants.TYPE_TIMESTAMP);
            Assert.assertEquals(1, reader.u8());
            Assert.assertEquals(2, reader.u8());
            Assert.assertEquals(0, reader.u8());
            Assert.assertEquals(1_000_000L, reader.i64());
            Assert.assertEquals(size, reader.position());
        }
    }

    @Test
    public void testZoneNameIsRejectedWithTheAcceptedForms() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer, -1, column("value", ColumnType.TIMESTAMP_MICRO));
                String[] zoneNameInputs = {
                        "2024-01-02T03:04:05EST",
                        "2024-01-02T03:04:05.123EST",
                        "2024-01-02T03:04:05.123456Europe/Berlin",
                        "2024-01-02T03:04:05.1234America/New_York",
                        "2024-01-02T03:04:05.1_2EST",
                        "2024-01-02 03:04:05.123Etc/GMT+2",
                        "2024-01-02T03:04:05America/Port-au-Prince",
                        "2024-01-02T03:04:05GMT0",
                        "2024-01-02T03:04:05europe/berlin",
                };
                for (String input : zoneNameInputs) {
                    assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                            () -> binding.stringColumn("value", input),
                            "column=value", "invalid timestamp text; a time zone must be Z, UTC, GMT or a numeric offset");
                }
                Assert.assertEquals(0, buffer.getRowCount());
            }
        });
    }

    @Test
    public void testNonZoneTimestampFailuresOmitZoneHint() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer, -1,
                        column("value", ColumnType.TIMESTAMP_MICRO),
                        column("nanos", ColumnType.TIMESTAMP_NANO));
                String[] nonZoneInputs = {
                        "10000-01-01T00:00:00.000Z",
                        "not-a-timestamp",
                        "2024-02-30T00:00:00EST",
                        "2024-01-02T03:04:05",
                        "2024-01-02T03:04:05+25:00",
                        "2024-01-02T03:04:05UTC+25",
                        "2024-01-02T03:04:05GMT-99",
                        "2024-01-02T03:04:05.12345Z",
                        "2024-01-02T03:04:05EST extra",
                        "2024-01-02T03:04:05!",
                };
                for (String input : nonZoneInputs) {
                    LineSenderSchemaException error = assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                            () -> binding.stringColumn("value", input),
                            "column=value", "invalid timestamp text");
                    Assert.assertFalse(input + ": " + error.getMessage(),
                            error.getMessage().contains("a time zone must be"));
                }
                LineSenderSchemaException nanoOverflow = assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> binding.stringColumn("nanos", "2500-01-01T00:00:00Z"),
                        "column=nanos", "invalid timestamp text");
                Assert.assertFalse(nanoOverflow.getMessage(),
                        nanoOverflow.getMessage().contains("a time zone must be"));
                Assert.assertEquals(0, buffer.getRowCount());
            }
        });
    }

    private static QwpTestWireReader tableReader(QwpWebSocketEncoder encoder, int size, int rows, String name, byte type) {
        QwpTestWireReader reader = tableHeader(encoder, size, rows, 1);
        Assert.assertEquals(name, reader.string());
        Assert.assertEquals(type, reader.u8());
        return reader;
    }

    private static int targetType(String value) {
        Assert.assertTrue(value, "TIMESTAMP".equals(value) || "TIMESTAMP_NANOS".equals(value));
        return "TIMESTAMP".equals(value) ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO;
    }

    private static CharSequence input(String kind, String value) {
        Assert.assertTrue(kind, "TEXT".equals(kind) || "UTF16_HEX".equals(kind));
        if ("<NULL>".equals(value)) {
            return null;
        }
        if ("TEXT".equals(kind)) {
            return value;
        }
        String[] units = value.split(",");
        char[] chars = new char[units.length];
        for (int i = 0; i < units.length; i++) {
            chars[i] = (char) Integer.parseInt(units[i], 16);
        }
        return new String(chars);
    }

    private static byte wireType(String value) {
        return "TIMESTAMP".equals(value) ? QwpConstants.TYPE_TIMESTAMP : QwpConstants.TYPE_TIMESTAMP_NANOS;
    }
}
