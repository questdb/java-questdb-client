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

package io.questdb.client.cutlass.http;

import io.questdb.client.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class HttpKeywords {

    public static boolean isChunked(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 7
                && (tok.byteAt(0) | 32) == 'c'
                && (tok.byteAt(1) | 32) == 'h'
                && (tok.byteAt(2) | 32) == 'u'
                && (tok.byteAt(3) | 32) == 'n'
                && (tok.byteAt(4) | 32) == 'k'
                && (tok.byteAt(5) | 32) == 'e'
                && (tok.byteAt(6) | 32) == 'd';
    }

    public static boolean isClose(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 5
                && (tok.byteAt(0) | 32) == 'c'
                && (tok.byteAt(1) | 32) == 'l'
                && (tok.byteAt(2) | 32) == 'o'
                && (tok.byteAt(3) | 32) == 's'
                && (tok.byteAt(4) | 32) == 'e';
    }

    public static boolean isConnectionClose(@Nullable Utf8Sequence value) {
        if (value == null) {
            return false;
        }
        final int len = value.size();
        int i = 0;
        while (i < len) {
            while (i < len && isOws(value.byteAt(i))) {
                i++;
            }
            int start = i;
            while (i < len && value.byteAt(i) != ',') {
                i++;
            }
            int end = i;
            while (end > start && isOws(value.byteAt(end - 1))) {
                end--;
            }
            if (end - start == 5
                    && (value.byteAt(start) | 32) == 'c'
                    && (value.byteAt(start + 1) | 32) == 'l'
                    && (value.byteAt(start + 2) | 32) == 'o'
                    && (value.byteAt(start + 3) | 32) == 's'
                    && (value.byteAt(start + 4) | 32) == 'e') {
                return true;
            }
            if (i < len && value.byteAt(i) == ',') {
                i++;
            }
        }
        return false;
    }

    public static boolean isGET(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 3
                && (tok.byteAt(0)) == 'G'
                && (tok.byteAt(1)) == 'E'
                && (tok.byteAt(2)) == 'T';
    }

    public static boolean isHeaderSetCookie(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 10
                && (tok.byteAt(0) | 32) == 's'
                && (tok.byteAt(1) | 32) == 'e'
                && (tok.byteAt(2) | 32) == 't'
                && (tok.byteAt(3)) == '-'
                && (tok.byteAt(4) | 32) == 'c'
                && (tok.byteAt(5) | 32) == 'o'
                && (tok.byteAt(6) | 32) == 'o'
                && (tok.byteAt(7) | 32) == 'k'
                && (tok.byteAt(8) | 32) == 'i'
                && (tok.byteAt(9) | 32) == 'e';
    }

    public static boolean isPOST(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 4
                && (tok.byteAt(0)) == 'P'
                && (tok.byteAt(1)) == 'O'
                && (tok.byteAt(2)) == 'S'
                && (tok.byteAt(3)) == 'T';
    }

    public static boolean isPUT(@Nullable Utf8Sequence tok) {
        return tok != null && tok.size() == 3
                && (tok.byteAt(0)) == 'P'
                && (tok.byteAt(1)) == 'U'
                && (tok.byteAt(2)) == 'T';
    }

    private static boolean isOws(byte b) {
        return b == ' ' || b == '\t';
    }

}