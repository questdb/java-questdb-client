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

package io.questdb.client.test.std.str;

import io.questdb.client.std.str.Utf8Sequence;
import io.questdb.client.std.str.Utf8String;
import io.questdb.client.std.str.Utf8StringSink;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class Utf8StringSinkTest {

    @Test
    public void testAsAsciiCharSequence() {
        Utf8StringSink sink = new Utf8StringSink();
        final String str = "foobar";
        sink.putAscii(str);
        TestUtils.assertEquals(str, sink.asAsciiCharSequence());
    }

    @Test
    public void testCharSequence() {
        Utf8StringSink sink = new Utf8StringSink(4);
        final String str = "Здравей свят";
        sink.put(str);
        byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
        TestUtils.assertEquals(expectedBytes, sink);
    }

    @Test
    public void testClear() {
        Utf8StringSink sink = new Utf8StringSink();
        final String str = "foobar";
        sink.putAscii(str);
        for (int i = str.length(); i > -1; i--) {
            sink.clear(i);
            TestUtils.assertEquals(str.substring(0, i), sink);
        }
    }

    @Test
    public void testPutAsciiCharArray() {
        Utf8StringSink sink = new Utf8StringSink(4);
        char[] chars = "xx1234567890yy".toCharArray();
        sink.putAscii(chars, 2, 0);
        sink.putAscii(chars, 2, -5);
        TestUtils.assertEquals("", sink);
        sink.putAscii("pre:");
        sink.putAscii(chars, 2, 10);
        TestUtils.assertEquals("pre:1234567890", sink);
        Assert.assertTrue(sink.isAscii());

        sink.clear();
        sink.put("Здравей");
        Assert.assertFalse(sink.isAscii());
        sink.putAscii(chars, 2, 10);
        TestUtils.assertEquals("Здравей1234567890", sink);
        Assert.assertFalse(sink.isAscii());
    }

    @Test
    public void testPutAsciiCharArrayRejectsBadBounds() {
        Utf8StringSink sink = new Utf8StringSink(4);
        sink.putAscii("keep");
        char[] chars = "abc".toCharArray();
        int[][] badRanges = {{-1, 1}, {0, 4}, {2, 2}, {3, 1}, {0, 1_000_000_000}, {Integer.MAX_VALUE, 1}};
        for (int[] range : badRanges) {
            try {
                sink.putAscii(chars, range[0], range[1]);
                Assert.fail("expected IndexOutOfBoundsException for start=" + range[0] + ", len=" + range[1]);
            } catch (IndexOutOfBoundsException expected) {
                // expected
            }
        }
        TestUtils.assertEquals("keep", sink);
    }

    @Test
    public void testPutUtf8Sequence() {
        Utf8StringSink sink = new Utf8StringSink(1);
        final String str = "こんにちは世界";
        final Utf8String utf8Str = new Utf8String(str);
        sink.put(utf8Str);
        byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
        TestUtils.assertEquals(expectedBytes, sink);
    }

    @Test
    public void testUtf8Encoding() {
        final int initialCapacity = 4;
        Utf8StringSink sink = new Utf8StringSink(initialCapacity);
        assertUtf8Encoding(sink, "Hello world");
        assertUtf8Encoding(sink, "Привет мир"); // Russian
        assertUtf8Encoding(sink, "你好世界"); // Chinese
        assertUtf8Encoding(sink, "こんにちは世界"); // Japanese
        assertUtf8Encoding(sink, "안녕하세요 세계"); // Korean
        assertUtf8Encoding(sink, "สวัสดีชาวโลก"); // Thai
        assertUtf8Encoding(sink, "مرحبا بالعالم");  // Arabic
        assertUtf8Encoding(sink, "שלום עולם"); // Hebrew
        assertUtf8Encoding(sink, "Γειά σου Κόσμε"); // Greek
        assertUtf8Encoding(sink, "���"); // 4 bytes code points
    }

    @Test
    public void testUtf8Sequence() {
        // non-ascii
        Utf8StringSink sink = new Utf8StringSink(4);
        final String str = "Здравей свят";
        final Utf8Sequence utf8str = new Utf8String(str);

        sink.put(utf8str);
        byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
        TestUtils.assertEquals(expectedBytes, sink);

        sink.clear();
        sink.put(utf8str, 2, 10);
        byte[] expectedBytes2 = "драв".getBytes(StandardCharsets.UTF_8);
        TestUtils.assertEquals(expectedBytes2, sink);

        // ascii
        final String str2 = "abcdefgh";
        final Utf8Sequence utf8str2 = new Utf8String(str2);

        sink.clear();
        sink.put(utf8str2, 2, 6);
        byte[] expectedBytes3 = "cdef".getBytes(StandardCharsets.UTF_8);
        TestUtils.assertEquals(expectedBytes3, sink);
    }

    private static void assertUtf8Encoding(Utf8StringSink sink, String s) {
        sink.clear();
        sink.put(s);

        int len = sink.size();
        byte[] bytes = new byte[len];
        for (int i = 0; i < len; i++) {
            bytes[i] = sink.byteAt(i);
        }

        TestUtils.assertEquals(s, new String(bytes, StandardCharsets.UTF_8));
    }
}
