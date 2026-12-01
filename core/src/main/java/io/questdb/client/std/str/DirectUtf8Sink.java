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

package io.questdb.client.std.str;

import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.bytes.DirectByteSink;
import io.questdb.client.std.bytes.NativeByteSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * UTF-8 sink backed by native memory.
 */
public class DirectUtf8Sink implements MutableUtf8Sink, BorrowableUtf8Sink, DirectUtf8Sequence, Closeable {
    private final AsciiCharSequence asciiCharSequence = new AsciiCharSequence();
    private final DirectByteSink sink;

    public DirectUtf8Sink(long initialCapacity) {
        this(initialCapacity, true);
    }

    public DirectUtf8Sink(long initialCapacity, boolean alloc) {
        sink = new DirectByteSink(initialCapacity, MemoryTag.NATIVE_DIRECT_UTF8_SINK, !alloc);
    }

    @Override
    public @NotNull CharSequence asAsciiCharSequence() {
        return asciiCharSequence.of(this);
    }

    @Override
    public @NotNull NativeByteSink borrowDirectByteSink() {
        return sink.borrowDirectByteSink();
    }

    @Override
    public byte byteAt(int index) {
        return sink.byteAt(index);
    }

    @Override
    public void clear() {
        sink.clear();
    }

    @Override
    public void close() {
        sink.close();
    }

    @Override
    public boolean isAscii() {
        return sink.isAscii();
    }

    @Override
    public long ptr() {
        return sink.ptr();
    }

    @Override
    public DirectUtf8Sink put(@Nullable Utf8Sequence us) {
        if (us == null) {
            return this;
        }
        setAscii(isAscii() & us.isAscii());
        final int size = us.size();
        final long dest = sink.ensureCapacity(size);
        us.writeTo(dest, 0, size);
        sink.advance(size);
        return this;
    }

    @Override
    public DirectUtf8Sink put(byte b) {
        assert b < 0 : "b is ascii";
        setAscii(false);
        sink.put(b);
        return this;
    }

    /**
     * Appends the bytes of {@code src} in {@code [lo, hi)} verbatim in a single bulk copy, rather than byte by
     * byte. The ascii hint is set to {@code false} conservatively (the bytes are treated as opaque), so callers
     * that rely on {@link #isAscii()} should not use this overload for ascii-only content.
     */
    public DirectUtf8Sink put(byte[] src, int lo, int hi) {
        // a real check, not an assert: this is public API doing an unchecked Unsafe.copyMemory, and client apps
        // typically run without -ea, so a bad range must fail with a clear exception rather than a native
        // out-of-bounds read that corrupts memory or crashes the JVM
        if (lo < 0 || hi > src.length || lo > hi) {
            throw new IndexOutOfBoundsException("put(byte[]) range out of bounds [lo=" + lo + ", hi=" + hi + ", len=" + src.length + ']');
        }
        final int len = hi - lo;
        if (len > 0) {
            setAscii(false);
            final long dest = sink.ensureCapacity(len);
            Unsafe.getUnsafe().copyMemory(src, Unsafe.BYTE_OFFSET + lo, null, dest, len);
            sink.advance(len);
        }
        return this;
    }

    @Override
    public DirectUtf8Sink putAny(byte b) {
        setAscii(isAscii() & b >= 0);
        sink.put(b);
        return this;
    }

    @Override
    public DirectUtf8Sink putAscii(char c) {
        sink.put((byte) c);
        return this;
    }

    @Override
    public DirectUtf8Sink putAscii(@Nullable CharSequence cs) {
        MutableUtf8Sink.super.putAscii(cs);
        return this;
    }

    @Override
    public DirectUtf8Sink putAscii(char @NotNull [] chars, int start, int len) {
        if (len > 0) {
            if (start < 0 || start > chars.length - len) {
                throw new IndexOutOfBoundsException("putAscii(char[]) range out of bounds [start=" + start + ", len=" + len + ", chars.length=" + chars.length + ']');
            }
            final long dest = sink.ensureCapacity(len);
            Utf8s.strCpyAscii(chars, start, len, dest);
            sink.advance(len);
        }
        return this;
    }

    @Override
    public DirectUtf8Sink putNonAscii(long lo, long hi) {
        setAscii(false);
        sink.put(lo, hi);
        return this;
    }

    @Override
    public int size() {
        return sink.size();
    }

    @Override
    public @NotNull String toString() {
        return Utf8s.stringFromUtf8Bytes(sink.lo(), sink.hi());
    }

    private void setAscii(boolean ascii) {
        sink.setAscii(ascii);
    }
}