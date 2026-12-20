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

import io.questdb.client.std.Chars;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

public class StringSink implements MutableUtf16Sink, CharSequence, Utf16Sink {

    private char[] buffer;
    private int pos;

    public StringSink() {
        this(16);
    }

    public StringSink(int initialCapacity) {
        this.buffer = new char[initialCapacity];
        this.pos = 0;
    }

    @Override
    public char charAt(int index) {
        return buffer[index];
    }

    public void clear(int pos) {
        this.pos = pos;
    }

    @Override
    public void clear() {
        clear(0);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof CharSequence) {
            CharSequence cs = (CharSequence) obj;
            int len = cs.length();
            if (len == pos) {
                for (int i = 0; i < len; i++) {
                    if (buffer[i] != cs.charAt(i)) {
                        return false;
                    }
                }
                return true;
            }
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Chars.hashCode(buffer, 0, pos);
    }

    @Override
    public int length() {
        return pos;
    }

    @Override
    public Utf16Sink put(@Nullable CharSequence cs) {
        if (cs != null) {
            int len = cs.length();
            checkCapacity(len);
            for (int i = 0; i < len; i++) {
                buffer[pos + i] = cs.charAt(i);
            }
            pos += len;
        }
        return this;
    }

    public Utf16Sink put(@NotNull CharSequence cs, int lo, int hi) {
        int len = hi - lo;
        checkCapacity(len);
        for (int i = lo; i < hi; i++) {
            buffer[pos + i - lo] = cs.charAt(i);
        }
        pos += len;
        return this;
    }

    @Override
    public Utf16Sink put(char c) {
        checkCapacity(1);
        buffer[pos++] = c;
        return this;
    }

    @Override
    public Utf16Sink putAscii(char @NotNull [] chars, int start, int len) {
        if (len > 0) {
            if (start < 0 || start > chars.length - len) {
                throw new IndexOutOfBoundsException("putAscii(char[]) range out of bounds [start=" + start + ", len=" + len + ", chars.length=" + chars.length + ']');
            }
            checkCapacity(len);
            System.arraycopy(chars, start, buffer, pos, len);
            pos += len;
        }
        return this;
    }

    @Override
    public @NotNull CharSequence subSequence(int lo, int hi) {
        return new String(buffer, lo, hi - lo);
    }

    /* Either IDEA or FireBug complain, annotation galore */
    @NotNull
    @Override
    public String toString() {
        return new String(buffer, 0, pos);
    }

    /**
     * Empties the sink AND overwrites its whole backing buffer, so nothing it has held remains readable
     * through it. Best-effort hygiene for a sink that carried a secret - a bearer token, a refresh token, a
     * device code - where {@link #clear()} is not enough: clear only rewinds the write position, leaving
     * every character past that position in the array, so a long secret followed by a short write stays
     * legible in the tail. It cannot reach a copy already handed out (a {@link #toString()} result, anything
     * downstream wrote elsewhere), only this sink's own storage.
     * <p>
     * Storage the sink has OUTGROWN is covered, but not by this method: {@link #checkCapacity(int)} zeroes
     * each array as it hands off to a larger one, because by the time wipe() runs those generations are
     * unreachable from here. Without that a sink small enough to grow while holding a secret - which is
     * every default-sized one that carries a token - would leave a full copy per growth on the heap, and
     * wiping the survivor would say nothing about them.
     */
    public void wipe() {
        Arrays.fill(buffer, (char) 0);
        pos = 0;
    }

    private void checkCapacity(int extra) {
        int len = pos + extra;
        if (buffer.length >= len) {
            return;
        }
        len = Math.max(pos * 2, len);
        final char[] n = new char[len];
        System.arraycopy(buffer, 0, n, 0, pos);
        // Zero the array being abandoned. wipe() can only reach the CURRENT buffer, so without this every
        // generation growth leaves behind keeps its contents legible on the heap until the collector happens
        // to overwrite that memory - which it is under no obligation to do, and a heap dump taken meanwhile
        // shows the lot. That is not hypothetical for the sinks wipe() exists for: OidcDeviceAuth's formSink
        // starts at 16 chars and builds "...&refresh_token=<token>&client_id=...&scope=...", so it grows
        // several times while already holding the whole refresh token, and each array it hands off carries a
        // copy of it. The WHOLE array is zeroed, not just the live prefix: a sink cleared after holding a
        // long secret keeps that secret past pos, which is the same retention wipe() itself closes.
        Arrays.fill(buffer, (char) 0);
        buffer = n;
    }
}
