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

package io.questdb.client.impl;

import io.questdb.client.std.ObjList;
import io.questdb.client.std.str.StringSink;

/**
 * Layer 1 of the QWP connect-string parser: a thin tokenizer over
 * {@link ConfStringParser}. It splits {@code schema::k=v;k=v} into the schema
 * and an ordered list of key/value pairs, preserving repeats so a multivalue
 * {@code addr} survives. Non-multi keys are resolved last-write-wins by
 * {@link ConfigView}.
 * <p>
 * Tokenizing (the {@code ;;} escaping, empty values, trailing {@code ;},
 * control-character rejection) is exactly {@link ConfStringParser}'s, so the
 * QWP consumers parse identically to the hand-rolled loops they replace.
 */
public final class ConfigString {

    private final ObjList<String> keys = new ObjList<>();
    private final int rawUtf8Bytes;
    private final String schema;
    private final ObjList<String> values = new ObjList<>();

    private ConfigString(String schema, int rawUtf8Bytes) {
        this.schema = schema;
        this.rawUtf8Bytes = rawUtf8Bytes;
    }

    /**
     * Tokenizes {@code input}. Throws {@link IllegalArgumentException} with a
     * colon-dialect message on a malformed string.
     */
    public static ConfigString parse(CharSequence input) {
        if (input == null || input.length() == 0) {
            throw new IllegalArgumentException("configuration string cannot be empty");
        }
        int utf8Bytes = utf8ByteLength(input);
        StringSink sink = new StringSink();
        int pos = ConfStringParser.of(input, sink);
        if (pos < 0) {
            throw new IllegalArgumentException("invalid configuration string: " + sink);
        }
        ConfigString cs = new ConfigString(sink.toString(), utf8Bytes);
        while (ConfStringParser.hasNext(input, pos)) {
            pos = ConfStringParser.nextKey(input, pos, sink);
            if (pos < 0) {
                throw new IllegalArgumentException("invalid configuration string: " + sink);
            }
            String key = sink.toString();
            pos = ConfStringParser.value(input, pos, sink);
            if (pos < 0) {
                throw new IllegalArgumentException("invalid configuration string: " + sink);
            }
            cs.keys.add(key);
            cs.values.add(sink.toString());
        }
        return cs;
    }

    /**
     * Returns the UTF-8 byte length of {@code text} without allocating a {@code byte[]},
     * matching {@code text.toString().getBytes(StandardCharsets.UTF_8).length} and saturating at
     * {@link Integer#MAX_VALUE} so multi-GiB inputs can never wrap negative.
     */
    public static int utf8ByteLength(CharSequence text) {
        long bytes = 0L;
        for (int i = 0, n = text.length(); i < n; i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                bytes += 1L;
            } else if (c < 0x800) {
                bytes += 2L;
            } else if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4L;
                i++;
            } else if (Character.isSurrogate(c)) {
                // StandardCharsets.UTF_8 encodes an unpaired surrogate as '?' (1 byte).
                bytes += 1L;
            } else {
                bytes += 3L;
            }
        }
        return bytes >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) bytes;
    }

    public String key(int i) {
        return keys.getQuick(i);
    }

    /**
     * Returns the exact UTF-8 byte length of the raw connect string passed to {@link #parse(CharSequence)}.
     */
    public int rawUtf8Bytes() {
        return rawUtf8Bytes;
    }

    public String schema() {
        return schema;
    }

    public int size() {
        return keys.size();
    }

    public String value(int i) {
        return values.getQuick(i);
    }
}
