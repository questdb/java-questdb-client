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

import io.questdb.client.std.Unsafe;
import io.questdb.client.std.bytes.DirectByteSink;
import io.questdb.client.std.bytes.NativeByteSink;
import io.questdb.client.std.str.DirectUtf8Sink;
import io.questdb.client.std.str.Utf8String;
import io.questdb.client.std.str.Utf8StringSink;
import io.questdb.client.test.AbstractTest;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

public class DirectUtf8SinkTest extends AbstractTest {

    // DirectByteSink.implCreate allocates at least this much however small a capacity it is asked for, so a
    // test that means to exercise growth has to write past it
    private static final int MIN_ALLOCATED_CAPACITY = 32;

    @Test
    public void testAsAsciiCharSequence() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            final String str = "foobar";
            sink.putAscii(str);
            TestUtils.assertEquals(str, sink.asAsciiCharSequence());
        }
    }

    @Test
    public void testPutAsciiCharArray() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            String expected = "01234567890123456789012345678901234567890123456789";
            char[] chars = ("xx" + expected + "yy").toCharArray();
            sink.putAscii(chars, 2, 0);
            sink.putAscii(chars, 2, -5);
            Assert.assertEquals(0, sink.size());
            sink.putAscii("pre:");
            sink.putAscii(chars, 2, expected.length());
            TestUtils.assertEquals("pre:" + expected, sink);
            Assert.assertTrue(sink.isAscii());

            sink.clear();
            sink.put("Здравей");
            Assert.assertFalse(sink.isAscii());
            sink.putAscii(chars, 2, 10);
            TestUtils.assertEquals("Здравей0123456789", sink);
            Assert.assertFalse(sink.isAscii());
        }
    }

    @Test
    public void testPutAsciiCharArrayRejectsBadBounds() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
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
    }

    @Test
    public void testBorrowNativeByteSink() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(16)) {
            final long ptr = sink.ptr();

            Assert.assertNotEquals(0, ptr);
            sink.put('a');
            sink.put('b');
            sink.put('c');
            Assert.assertEquals(3, sink.size());
            Assert.assertEquals((byte) 'a', sink.byteAt(0));
            Assert.assertEquals((byte) 'b', sink.byteAt(1));
            Assert.assertEquals((byte) 'c', sink.byteAt(2));

            try (NativeByteSink directSink = sink.borrowDirectByteSink()) {
                final long impl = directSink.ptr();
                Assert.assertNotEquals(ptr, impl);
                final long implPtr = Unsafe.getUnsafe().getLong(impl);
                Unsafe.getUnsafe().putByte(implPtr, (byte) 'd');
                Unsafe.getUnsafe().putLong(impl, implPtr + 1);
                Assert.assertEquals(4, sink.size());
                final long newImplPtr = DirectByteSink.implBook(impl, 400);
                Assert.assertEquals(newImplPtr, Unsafe.getUnsafe().getLong(impl));
                final long implLo = Unsafe.getUnsafe().getLong(impl + 8);
                final long implHi = Unsafe.getUnsafe().getLong(impl + 16);
                Assert.assertEquals(512, implHi - implLo);
            }

            Assert.assertEquals(4, sink.size());
            Assert.assertEquals((byte) 'a', sink.byteAt(0));
            Assert.assertEquals((byte) 'b', sink.byteAt(1));
            Assert.assertEquals((byte) 'c', sink.byteAt(2));
            Assert.assertEquals((byte) 'd', sink.byteAt(3));
        }
    }

    @Test
    public void testCreateEmpty() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(0)) {
            Assert.assertEquals(0, sink.size());
            final long ptr = sink.ptr();
            Assert.assertNotEquals(0, ptr);

            sink.put('a');
            Assert.assertEquals(1, sink.size());
            Assert.assertEquals(ptr, sink.ptr());

            sink.clear();
            Assert.assertEquals(0, sink.size());
            Assert.assertEquals(ptr, sink.ptr());

            Utf8StringSink onHeapSink = new Utf8StringSink();
            for (int i = 0; i < 40; i++) {
                onHeapSink.put('a');
            }

            sink.put(onHeapSink);
            Assert.assertEquals(40, sink.size());
        }
    }

    @Test
    public void testDirectUtf8Sequence() {
        try (DirectUtf8Sink srcSink = new DirectUtf8Sink(4); DirectUtf8Sink destSink = new DirectUtf8Sink(4)) {
            final String str = "Здравей свят";
            srcSink.put(str);
            final byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
            TestUtils.assertEquals(expectedBytes, srcSink);
            destSink.put(srcSink);
            TestUtils.assertEquals(expectedBytes, destSink);
        }
    }

    @Test
    public void testPutByteArrayRange() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            final byte[] src = "abcdefgh".getBytes(StandardCharsets.UTF_8);

            // a partial range [2, 5) copies exactly "cde"
            sink.put(src, 2, 5);
            Assert.assertEquals(3, sink.size());
            TestUtils.assertEquals("cde".getBytes(StandardCharsets.UTF_8), sink);
            // the bulk overload sets the ascii hint to false conservatively, even for ascii bytes
            Assert.assertFalse(sink.isAscii());

            // an empty range [3, 3) is a no-op
            final int sizeBefore = sink.size();
            sink.put(src, 3, 3);
            Assert.assertEquals(sizeBefore, sink.size());

            // a full range [0, len) appends the whole array
            sink.clear();
            sink.put(src, 0, src.length);
            Assert.assertEquals(src.length, sink.size());
            TestUtils.assertEquals(src, sink);
        }
    }

    @Test
    public void testPutByteArrayRangeGrowsTheSink() {
        // DirectByteSink's native create allocates a MINIMUM of 32 bytes however small a capacity it is
        // asked for, so a handful of bytes into a new DirectUtf8Sink(4) never reallocates - the sibling test
        // above used to claim it did. Cross the floor for real: a range longer than 32 bytes must reallocate
        // mid-copy, and the whole payload must survive that move, contiguous and in order.
        final byte[] src = new byte[MIN_ALLOCATED_CAPACITY * 4];
        for (int i = 0; i < src.length; i++) {
            src[i] = (byte) ('a' + (i % 26));
        }
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            // seed a few bytes first, so the growing copy has existing content to preserve rather than
            // starting from an empty sink
            sink.put(src, 0, 3);
            final int lo = 3;
            final int hi = lo + MIN_ALLOCATED_CAPACITY + 17; // comfortably past the floor, and not a round number
            sink.put(src, lo, hi);

            Assert.assertTrue("preconditions: the payload must exceed the 32-byte floor",
                    sink.size() > MIN_ALLOCATED_CAPACITY);
            Assert.assertEquals(3 + (hi - lo), sink.size());
            final byte[] expected = new byte[3 + (hi - lo)];
            System.arraycopy(src, 0, expected, 0, 3);
            System.arraycopy(src, lo, expected, 3, hi - lo);
            TestUtils.assertEquals(expected, sink);

            // and it keeps growing across repeated appends, not just the first reallocation
            for (int i = 0; i < 8; i++) {
                sink.put(src, 0, src.length);
            }
            Assert.assertEquals(3 + (hi - lo) + 8 * src.length, sink.size());
            Assert.assertEquals((byte) src[0], sink.byteAt(3 + (hi - lo)));
        }
    }

    @Test
    public void testPutByteArrayRangeRejectsBadBounds() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            final byte[] src = {1, 2, 3};
            // a bad range must throw rather than run an unchecked native copy (asserts are off in client apps)
            assertBadRange(sink, src, -1, 2); // lo < 0
            assertBadRange(sink, src, 0, 4);  // hi > len
            assertBadRange(sink, src, 2, 1);  // lo > hi
            Assert.assertEquals("a rejected put must not advance the sink", 0, sink.size());
        }
    }

    @Test
    public void testPutUtf8Sequence() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(1)) {
            final String str = "こんにちは世界";
            final Utf8String utf8Str = new Utf8String(str);
            sink.put(utf8Str);
            byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
            TestUtils.assertEquals(expectedBytes, sink);
        }
    }

    @Test
    public void testResize() {
        final String expected = "a\n" +
                "b\n" +
                "c\n" +
                "d\n" +
                "e\n" +
                "f\n" +
                "g\n" +
                "h\n" +
                "i\n" +
                "j\n" +
                "k\n" +
                "l\n" +
                "m\n" +
                "n\n" +
                "o\n" +
                "p\n" +
                "q\n" +
                "r\n" +
                "s\n" +
                "t\n" +
                "u\n" +
                "v\n" +
                "w\n" +
                "x\n" +
                "y\n" +
                "z\n" +
                "{\n" +
                "|\n" +
                "}\n" +
                "~\n";

        final int initialCapacity = 4;
        try (DirectUtf8Sink sink = new DirectUtf8Sink(initialCapacity)) {
            for (int i = 0; i < 30; i++) {
                sink.put((char) ('a' + i)).put('\n');
            }
            TestUtils.assertEquals(expected, sink.toString());
            sink.clear();
            for (int i = 0; i < 30; i++) {
                sink.put((char) ('a' + i)).put('\n');
            }
            TestUtils.assertEquals(expected, sink.toString());

            Assert.assertTrue(sink.size() > 0);
        }
    }

    @Test
    public void testUtf8Encoding() {
        final int initialCapacity = 4;
        try (DirectUtf8Sink sink = new DirectUtf8Sink(initialCapacity)) {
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
    }

    @Test
    public void testUtf8Sequence() {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(4)) {
            final String str = "Здравей свят";
            sink.put(str);
            final byte[] expectedBytes = str.getBytes(StandardCharsets.UTF_8);
            TestUtils.assertEquals(expectedBytes, sink);
        }
    }

    private static void assertBadRange(DirectUtf8Sink sink, byte[] src, int lo, int hi) {
        try {
            sink.put(src, lo, hi);
            Assert.fail("expected IndexOutOfBoundsException for lo=" + lo + ", hi=" + hi);
        } catch (IndexOutOfBoundsException expected) {
            // ok: the public overload range-checks before the native copy
        }
    }

    private static void assertUtf8Encoding(DirectUtf8Sink sink, String s) {
        sink.clear();
        sink.put(s);

        long ptr = sink.ptr();
        int len = sink.size();
        byte[] bytes = new byte[len];
        for (int i = 0; i < len; i++) {
            bytes[i] = Unsafe.getUnsafe().getByte(ptr + i);
        }

        TestUtils.assertEquals(s, new String(bytes, StandardCharsets.UTF_8));
    }
}
