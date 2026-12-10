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

package io.questdb.client.test.cutlass.qwp.protocol;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.assertReason;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.binding;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.column;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.known;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.missing;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.parameterizedColumn;
import static io.questdb.client.test.cutlass.qwp.protocol.QwpSchemaTestFixtures.tableHeader;
import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

public class QwpSchemaBindingStringIPv4Test {

    @Test
    public void testValidAndNullStringsUseExactIPv4Wire() throws Exception {
        assertMemoryLeak(() -> {
            Object[][] validCases = {
                    {"0.0.0.1", 0x00000001},
                    {"0.0.0.01", 0x00000001},
                    {"01.02.03.04", 0x01020304},
                    {"001.002.003.004", 0x01020304},
                    {"10.0.0.1", 0x0a000001},
                    {"127.0.0.1", 0x7f000001},
                    {"128.0.0.0", Integer.MIN_VALUE},
                    {"192.168.1.1", 0xc0a80101},
                    {"255.255.255.254", -2},
                    {"255.255.255.255", -1},
            };
            for (Object[] tc : validCases) {
                String input = (String) tc[0];
                int expected = (Integer) tc[1];
                try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                     QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                    QwpSchemaBinding binding = binding(buffer, column("value", ColumnType.IPv4));
                    binding.stringColumn("value", input);
                    buffer.nextRow();
                    int size = encoder.encode(buffer);
                    QwpTestWireReader reader = tableHeader(encoder, size, 1, 1);
                    Assert.assertEquals("value", reader.string());
                    Assert.assertEquals(QwpConstants.TYPE_IPv4, reader.u8());
                    Assert.assertEquals(input, 0, reader.u8());
                    Assert.assertEquals(input, expected, reader.i32());
                    Assert.assertEquals(input, size, reader.position());
                }
            }

            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer, column("value", ColumnType.IPv4));
                binding.stringColumn("value", null);
                buffer.nextRow();
                int size = encoder.encode(buffer);
                QwpTestWireReader reader = tableHeader(encoder, size, 1, 1);
                Assert.assertEquals("value", reader.string());
                Assert.assertEquals(QwpConstants.TYPE_IPv4, reader.u8());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(size, reader.position());
            }
        });
    }

    @Test
    public void testRejectsZeroNullEmptyMalformedAndNonAsciiStrings() throws Exception {
        assertMemoryLeak(() -> {
            String[] invalidInputs = {
                    "",
                    "   ",
                    "null",
                    "NULL",
                    "Null",
                    "nUlL",
                    "0.0.0.0",
                    "00.0.0.0",
                    "000.000.000.000",
                    "0.00.000.0",
                    ".0.0.0.0.",
                    ".1.2.3.4",
                    "1.2.3.4.",
                    ".....1.2.3.4......",
                    "1..2.3.4",
                    ".",
                    "....",
                    "1.-2.3.4",
                    "-1.2.3.4",
                    "1.-0.3.4",
                    "1.+2.3.4",
                    "+1.2.3.4",
                    "1.2_3.4.5",
                    "256.0.0.1",
                    "1.2.3.256",
                    "1.2.3.999",
                    "0001.0.0.1",
                    "0000000000000000.0.0.1",
                    "1.2.3",
                    "100.200.1",
                    "100.200.1.",
                    "1.2.3.4.5",
                    " 1.2.3.4",
                    "1.2.3.4 ",
                    "1. 2.3.4",
                    "1.2.3.4\n",
                    "1.2.3.4\0",
                    "1.2.3.x",
                    "not-an-ip",
                    "1.2.3.\uff14",
                    "1.2.3.\u0661",
                    "1.2.3.\u00e9",
            };
            for (String input : invalidInputs) {
                try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                    QwpSchemaBinding binding = binding(buffer, column("value", ColumnType.IPv4));
                    assertReason(
                            LineSenderSchemaException.Reason.INVALID_VALUE,
                            () -> binding.stringColumn("value", input),
                            "column=value",
                            "inputType=STRING",
                            "targetType=IPv4",
                            "invalid IPv4 text"
                    );
                    Assert.assertEquals("rejected input must record schema column index: " + input,
                            0, binding.getRejectedColumnIndex());
                    buffer.cancelCurrentRow();
                    buffer.rollbackUncommittedColumns();
                    Assert.assertEquals(0, buffer.getColumnDefs().length);
                }
            }
        });
    }

    @Test
    public void testDuplicateNullOmissionMutableInputRollbackAndReset() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
                 QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer,
                        column("a", ColumnType.IPv4), column("bad", ColumnType.LONG), column("c", ColumnType.IPv4));

                binding.stringColumn("a", null).stringColumn("a", "10.0.0.1");
                buffer.nextRow();

                // stringColumn() parses mutable CharSequence immediately; later mutation and invalid duplicate have no effect.
                StringBuilder mutable = new StringBuilder("192.168.1.1");
                binding.stringColumn("a", mutable).stringColumn("a", "0.0.0.0");
                mutable.replace(0, mutable.length(), "1.1.1.1");
                buffer.nextRow();

                buffer.nextRow();

                binding.stringColumn("a", "10.0.0.2");
                assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> binding.stringColumn("bad", "10.0.0.3"));
                buffer.cancelCurrentRow();
                buffer.rollbackUncommittedColumns();

                binding.stringColumn("c", "128.0.0.0");
                buffer.nextRow();

                int size = encoder.encode(buffer);
                QwpTestWireReader reader = tableHeader(encoder, size, 4, 2);
                Assert.assertEquals("a", reader.string());
                Assert.assertEquals(QwpConstants.TYPE_IPv4, reader.u8());
                Assert.assertEquals("c", reader.string());
                Assert.assertEquals(QwpConstants.TYPE_IPv4, reader.u8());
                // Column a: row 0 NULL, row 1 192.168.1.1, row 2 NULL, row 3 NULL -> bitmap 0b1101 = 13
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(13, reader.u8());
                Assert.assertEquals(0xc0a80101, reader.i32());
                // Column c: row 0..2 NULL, row 3 128.0.0.0 -> bitmap 0b0111 = 7
                Assert.assertEquals(1, reader.u8());
                Assert.assertEquals(7, reader.u8());
                Assert.assertEquals(Integer.MIN_VALUE, reader.i32());
                Assert.assertEquals(size, reader.position());

                buffer.reset();
                binding.stringColumn("a", "0.0.0.1");
                buffer.nextRow();
                int resetSize = encoder.encode(buffer);
                QwpTestWireReader reset = tableHeader(encoder, resetSize, 1, 2);
                Assert.assertEquals("a", reset.string());
                Assert.assertEquals(QwpConstants.TYPE_IPv4, reset.u8());
                Assert.assertEquals("c", reset.string());
                Assert.assertEquals(QwpConstants.TYPE_IPv4, reset.u8());
                Assert.assertEquals(0, reset.u8());
                Assert.assertEquals(1, reset.i32());
                Assert.assertEquals(1, reset.u8());
                Assert.assertEquals(1, reset.u8());
                Assert.assertEquals(resetSize, reset.position());

                buffer.clear();
                Assert.assertThrows(IllegalStateException.class, () -> binding.stringColumn("a", "10.0.0.1"));
            }
        });
    }

    @Test
    public void testMissingStringInferenceRemainsVarchar() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = new QwpSchemaBinding(buffer, missing());
                binding.stringColumn("value", "192.168.1.1");
                buffer.nextRow();
                Assert.assertEquals(QwpConstants.TYPE_VARCHAR, buffer.getColumnDefs()[0].getTypeCode());
            }
        });
    }

    @Test
    public void testParameterizedDesignatedAndSymbolTargetsRemainUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = binding(buffer,
                        parameterizedColumn("param", ColumnType.IPv4),
                        column("ip", ColumnType.IPv4));
                assertReason(LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE,
                        () -> binding.stringColumn("param", "10.0.0.1"),
                        "parameterized target type");
                Assert.assertEquals(0, binding.getRejectedColumnIndex());
                binding.clearRejectedColumnIndex();
                buffer.cancelCurrentRow();
                buffer.rollbackUncommittedColumns();

                assertReason(LineSenderSchemaException.Reason.INVALID_VALUE,
                        () -> binding.symbol("ip", "10.0.0.1"),
                        "conversion is not implemented");
                Assert.assertEquals(1, binding.getRejectedColumnIndex());
            }
            try (QwpTableBuffer buffer = new QwpTableBuffer("t")) {
                QwpSchemaBinding binding = new QwpSchemaBinding(buffer,
                        known(0, column("ts", ColumnType.IPv4)));
                assertReason(LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE,
                        () -> binding.stringColumn("ts", "10.0.0.1"));
            }
        });
    }
}
