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

import io.questdb.client.std.Chars;

/**
 * Decides which text of a connect string an error may repeat. A secret can stand
 * anywhere in a mistyped string, so an error repeats a text only when it can be what
 * its place takes. Otherwise the error names the option and the length of the text.
 */
public final class ConfigErrorText {
    // An IPv6 address of eight groups in brackets, with a port.
    private static final int MAX_ADDRESS_COLONS = 8;
    private static final int MAX_HOST_LABEL_LENGTH = 63;
    // The longest option name: catch_up_cap_gap_min_escalation_window_millis.
    private static final int MAX_NAME_LENGTH = 45;
    // Every number and keyword that an option takes is shorter, and so is a port.
    private static final int MAX_VALUE_LENGTH = 30;
    private static final String[] SECRET_OPTIONS = {
            "token", "password", "pass", "tls_roots_password", "discovery_tls_key", "tls_key"
    };

    private ConfigErrorText() {
    }

    /**
     * An entry of {@code addr}, or its number when the entry does not look like an address. This decides only what an
     * error shows: a host that looks odd can still be a name that the machine resolves.
     */
    public static String address(CharSequence entry, int entryNumber) {
        if (isAddress(entry)) {
            return entry.toString();
        }
        String hint = Chars.indexOf(entry, 0, entry.length(), '/') < 0
                ? "" : "; addr takes host or host:port, without scheme or path";
        return "entry " + entryNumber + ' ' + notShown(entry, hint);
    }

    /**
     * Refuses a value that swallowed an option with a secret, because a blank, a comma, an
     * ampersand or two semicolons stand between them. Later errors and logs repeat the value
     * as it is.
     */
    public static void checkSeparated(String option, CharSequence value) {
        String swallowed = swallowedSecretOption(value);
        if (swallowed != null) {
            throw new IllegalArgumentException("invalid " + option + ": it holds the option " + swallowed
                    + "; options are separated by one ';'");
        }
    }

    /**
     * Free text, such as a user name or a path: only an option with a secret in it hides it.
     */
    public static String freeText(CharSequence text) {
        return swallowedSecretOption(text) == null ? text.toString() : notShown(text);
    }

    /**
     * An option name, a scheme or another identifier.
     */
    public static String name(CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            char c = text.charAt(i);
            if (!(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-')) {
                return value(text);
            }
        }
        return text.length() <= MAX_NAME_LENGTH ? text.toString() : notShown(text);
    }

    /**
     * The value of an option that takes a number or a keyword.
     */
    public static String value(CharSequence text) {
        return text.length() <= MAX_VALUE_LENGTH && !hasBlankOrEquals(text) ? text.toString() : notShown(text);
    }

    private static boolean hasBlankOrEquals(CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            if (text.charAt(i) == '=' || isBlank(text.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tells whether the text has only characters and lengths that a host, with or without a port, usually has.
     */
    private static boolean isAddress(CharSequence text) {
        int colons = 0;
        int partLength = 0;
        for (int i = 0, n = text.length(), c; i < n; i += Character.charCount(c)) {
            c = Character.codePointAt(text, i);
            if (c == ':') {
                colons++;
                partLength = 0;
            } else if (c == '.') {
                partLength = 0;
            } else if (!Character.isLetterOrDigit(c) && !isCombiningMark(c) && "-_%[]".indexOf(c) < 0) {
                return false;
            } else if (++partLength > (colons == 0 ? MAX_HOST_LABEL_LENGTH : MAX_VALUE_LENGTH)) {
                return false;
            }
        }
        return colons <= MAX_ADDRESS_COLONS;
    }

    // The other white space is a control character, which the parser refuses.
    private static boolean isBlank(char c) {
        return Character.isSpaceChar(c);
    }

    // Part of how many scripts spell a name, and of a letter whose accent is a character of its own.
    private static boolean isCombiningMark(int codePoint) {
        int type = Character.getType(codePoint);
        return type == Character.NON_SPACING_MARK || type == Character.COMBINING_SPACING_MARK
                || type == Character.ENCLOSING_MARK;
    }

    private static String notShown(CharSequence text) {
        return notShown(text, "");
    }

    private static String notShown(CharSequence text, String hint) {
        return "<not shown, " + text.length() + " characters"
                + (hasBlankOrEquals(text) ? "; options are separated by ';'" : "") + hint + '>';
    }

    private static String swallowedSecretOption(CharSequence value) {
        String text = value.toString();
        for (int equals = text.indexOf('='); equals >= 0; equals = text.indexOf('=', equals + 1)) {
            int end = equals;
            while (end > 0 && isBlank(text.charAt(end - 1))) {
                end--;
            }
            for (String option : SECRET_OPTIONS) {
                int start = end - option.length();
                if (start > 0 && (isBlank(text.charAt(start - 1)) || ";,&".indexOf(text.charAt(start - 1)) >= 0)
                        && text.regionMatches(true, start, option, 0, option.length())) {
                    return option;
                }
            }
        }
        return null;
    }
}
