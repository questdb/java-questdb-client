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

import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.client.cutlass.qwp.protocol.QwpConstants.*;

public class QwpConstantsTest {

    @Test
    public void testEgressVersion3Constants() {
        // Wire constants: the server sends these values to a version 3 query client.
        Assert.assertEquals(1, VERSION);
        // QuestDB 9.4.0 to 9.4.2 negotiate version 2 for another wire format
        Assert.assertEquals(2, VERSION_2_RETIRED);
        Assert.assertEquals(3, VERSION_3);
        Assert.assertEquals(VERSION_3, EGRESS_MAX_VERSION);
        Assert.assertEquals(0x19, TYPE_INTERVAL);
        Assert.assertEquals(0x1A, TYPE_NULL);
        Assert.assertEquals(0x1B, TYPE_STRING);
        Assert.assertEquals(0x1C, TYPE_LONG128);
        Assert.assertEquals(0, INTERVAL_UNIT_RAW);
        Assert.assertEquals(1, INTERVAL_UNIT_MICROS);
        Assert.assertEquals(2, INTERVAL_UNIT_NANOS);
    }

    @Test
    public void testFlagBitPositions() {
        // Verify flag bits are at correct positions
        Assert.assertEquals(0x04, FLAG_GORILLA);
        Assert.assertEquals(0x08, FLAG_DELTA_SYMBOL_DICT);
    }

    @Test
    public void testGetFixedTypeSize() {
        Assert.assertEquals(0, QwpConstants.getFixedTypeSize(TYPE_BOOLEAN)); // Bit-packed
        Assert.assertEquals(1, QwpConstants.getFixedTypeSize(TYPE_BYTE));
        Assert.assertEquals(2, QwpConstants.getFixedTypeSize(TYPE_SHORT));
        Assert.assertEquals(2, QwpConstants.getFixedTypeSize(TYPE_CHAR));
        Assert.assertEquals(4, QwpConstants.getFixedTypeSize(TYPE_INT));
        Assert.assertEquals(4, QwpConstants.getFixedTypeSize(TYPE_IPv4));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_LONG));
        Assert.assertEquals(4, QwpConstants.getFixedTypeSize(TYPE_FLOAT));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_DOUBLE));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_TIMESTAMP));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_TIMESTAMP_NANOS));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_DATE));
        Assert.assertEquals(16, QwpConstants.getFixedTypeSize(TYPE_UUID));
        Assert.assertEquals(32, QwpConstants.getFixedTypeSize(TYPE_LONG256));
        Assert.assertEquals(8, QwpConstants.getFixedTypeSize(TYPE_DECIMAL64));
        Assert.assertEquals(16, QwpConstants.getFixedTypeSize(TYPE_DECIMAL128));
        Assert.assertEquals(32, QwpConstants.getFixedTypeSize(TYPE_DECIMAL256));
        Assert.assertEquals(16, QwpConstants.getFixedTypeSize(TYPE_INTERVAL));
        Assert.assertEquals(16, QwpConstants.getFixedTypeSize(TYPE_LONG128));

        Assert.assertEquals(-1, QwpConstants.getFixedTypeSize(TYPE_SYMBOL));
        Assert.assertEquals(-1, QwpConstants.getFixedTypeSize(TYPE_STRING));
        // a NULL column carries no values
        Assert.assertEquals(-1, QwpConstants.getFixedTypeSize(TYPE_NULL));
        Assert.assertEquals(-1, QwpConstants.getFixedTypeSize(TYPE_DOUBLE_ARRAY));
        Assert.assertEquals(-1, QwpConstants.getFixedTypeSize(TYPE_LONG_ARRAY));
    }

    @Test
    public void testGetTypeName() {
        Assert.assertEquals("BOOLEAN", QwpConstants.getTypeName(TYPE_BOOLEAN));
        Assert.assertEquals("INT", QwpConstants.getTypeName(TYPE_INT));
        Assert.assertEquals("IPv4", QwpConstants.getTypeName(TYPE_IPv4));
        Assert.assertEquals("VARCHAR", QwpConstants.getTypeName(TYPE_VARCHAR));
        Assert.assertEquals("TIMESTAMP", QwpConstants.getTypeName(TYPE_TIMESTAMP));
        Assert.assertEquals("TIMESTAMP_NANOS", QwpConstants.getTypeName(TYPE_TIMESTAMP_NANOS));
        Assert.assertEquals("DOUBLE_ARRAY", QwpConstants.getTypeName(TYPE_DOUBLE_ARRAY));
        Assert.assertEquals("LONG_ARRAY", QwpConstants.getTypeName(TYPE_LONG_ARRAY));
        Assert.assertEquals("DECIMAL64", QwpConstants.getTypeName(TYPE_DECIMAL64));
        Assert.assertEquals("DECIMAL128", QwpConstants.getTypeName(TYPE_DECIMAL128));
        Assert.assertEquals("DECIMAL256", QwpConstants.getTypeName(TYPE_DECIMAL256));
        Assert.assertEquals("CHAR", QwpConstants.getTypeName(TYPE_CHAR));
        Assert.assertEquals("INTERVAL", QwpConstants.getTypeName(TYPE_INTERVAL));
        Assert.assertEquals("NULL", QwpConstants.getTypeName(TYPE_NULL));
        Assert.assertEquals("STRING", QwpConstants.getTypeName(TYPE_STRING));
        Assert.assertEquals("LONG128", QwpConstants.getTypeName(TYPE_LONG128));

        // Type codes with high bit set are unknown — the high bit is not used
        byte badInt = (byte) (TYPE_INT | 0x80);
        Assert.assertTrue(QwpConstants.getTypeName(badInt).startsWith("UNKNOWN"));
    }

    @Test
    public void testHeaderSize() {
        Assert.assertEquals(12, HEADER_SIZE);
    }

    @Test
    public void testIsFixedWidthType() {
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_BOOLEAN));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_BYTE));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_SHORT));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_CHAR));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_INT));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_IPv4));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_LONG));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_FLOAT));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_DOUBLE));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_TIMESTAMP));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_TIMESTAMP_NANOS));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_DATE));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_UUID));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_LONG256));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_DECIMAL64));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_DECIMAL128));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_DECIMAL256));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_INTERVAL));
        Assert.assertTrue(QwpConstants.isFixedWidthType(TYPE_LONG128));

        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_SYMBOL));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_NULL));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_GEOHASH));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_VARCHAR));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_STRING));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_DOUBLE_ARRAY));
        Assert.assertFalse(QwpConstants.isFixedWidthType(TYPE_LONG_ARRAY));
    }

    @Test
    public void testIsSupportedVersion() {
        // the query client asks for version 3 and speaks versions 1 and 3:
        // QuestDB 9.4.0 to 9.4.2 negotiate version 2 for an earlier wire format
        Assert.assertFalse(QwpConstants.isSupportedVersion(Integer.MIN_VALUE, 3));
        Assert.assertFalse(QwpConstants.isSupportedVersion(-1, 3));
        Assert.assertFalse(QwpConstants.isSupportedVersion(0, 3));
        Assert.assertTrue(QwpConstants.isSupportedVersion(1, 3));
        Assert.assertFalse(QwpConstants.isSupportedVersion(2, 3));
        Assert.assertTrue(QwpConstants.isSupportedVersion(3, 3));
        Assert.assertFalse(QwpConstants.isSupportedVersion(4, 3));
        Assert.assertFalse(QwpConstants.isSupportedVersion(Integer.MAX_VALUE, 3));
        // the sender asks for version 1, and speaks only that
        Assert.assertFalse(QwpConstants.isSupportedVersion(0, 1));
        Assert.assertTrue(QwpConstants.isSupportedVersion(1, 1));
        Assert.assertFalse(QwpConstants.isSupportedVersion(2, 1));
        Assert.assertFalse(QwpConstants.isSupportedVersion(3, 1));
        // asking for version 2 at most does not make the client speak it
        Assert.assertTrue(QwpConstants.isSupportedVersion(1, 2));
        Assert.assertFalse(QwpConstants.isSupportedVersion(2, 2));
    }

    @Test
    public void testMagicBytesValue() {
        // "QWP1" in ASCII: Q=0x51, W=0x57, P=0x50, 1=0x31
        // Little-endian: 0x31505751
        Assert.assertEquals(0x31505751, MAGIC_MESSAGE);

        // Verify ASCII encoding
        byte[] expected = new byte[]{'Q', 'W', 'P', '1'};
        Assert.assertEquals((byte) (MAGIC_MESSAGE & 0xFF), expected[0]);
        Assert.assertEquals((byte) ((MAGIC_MESSAGE >> 8) & 0xFF), expected[1]);
        Assert.assertEquals((byte) ((MAGIC_MESSAGE >> 16) & 0xFF), expected[2]);
        Assert.assertEquals((byte) ((MAGIC_MESSAGE >> 24) & 0xFF), expected[3]);
    }

    @Test
    public void testMaxColumnsPerTable() {
        Assert.assertEquals(2048, MAX_COLUMNS_PER_TABLE);
    }
}
