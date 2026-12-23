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

package io.questdb.client.cutlass.qwp.client.managed;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Strict A1 {@code mc/1} JSON parser and canonical JSON encoder (Java 8 compatible, zero
 * external dependencies).
 *
 * <p>Matches Rust {@code managed-types::canonical} and {@code coordinator-client::strict_json}
 * byte-for-byte:
 * <ul>
 *   <li>UTF-8 strict decoding, configurable byte cap (default 16 KiB), max nesting depth 16</li>
 *   <li>Rejects duplicate object keys (after string unescaping)</li>
 *   <li>Rejects floating-point numbers and exponents</li>
 *   <li>Rejects trailing non-whitespace bytes after the root value</li>
 *   <li>Canonical encoding sorts object keys lexicographically by ASCII name, omits whitespace,
 *       preserves explicit {@code null} fields, and rejects non-ASCII strings</li>
 * </ul>
 */
public final class StrictMc1Json {

    public static final String FORMAT_MC1 = "mc/1";
    public static final int MAX_JSON_DEPTH = 16;
    public static final int MAX_WIRE_JSON_BYTES = 16_384;
    public static final String QUESTDB_LONG_NULL_UUID = "80000000-0000-0000-8000-000000000000";
    // A key of 256 bits needs at least 50 characters of those that a code takes.
    private static final int MAX_CODE_LENGTH = 45;

    private StrictMc1Json() {
    }

    public static String encodeCanonical(Object value) {
        StringBuilder sb = new StringBuilder(256);
        writeCanonical(value, sb);
        return sb.toString();
    }

    public static byte[] encodeCanonicalBytes(Object value) {
        return encodeCanonical(value).getBytes(StandardCharsets.US_ASCII);
    }

    public static boolean isPrintableAsciiNoWs(String s) {
        if (s == null) {
            return false;
        }
        for (int i = 0, n = s.length(); i < n; i++) {
            char c = s.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    public static Object parse(byte[] bytes, int maxBytes, int maxDepth) {
        if (bytes == null) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.INVALID_JSON, "JSON input is null");
        }
        if (bytes.length > maxBytes) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "JSON message exceeds " + maxBytes + " bytes: " + bytes.length
            );
        }
        String text = decodeStrictUtf8(bytes);
        Parser parser = new Parser(text, maxDepth);
        Object value = parser.parseValue(0);
        parser.skipWhitespace();
        if (parser.pos != parser.len) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "trailing bytes after JSON root value"
            );
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> parseObject(byte[] bytes, int maxBytes) {
        Object root = parse(bytes, maxBytes, MAX_JSON_DEPTH);
        if (!(root instanceof Map)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "mc/1 message root must be a JSON object"
            );
        }
        return (Map<String, Object>) root;
    }

    public static long parsePositiveCounter(String raw, String field) {
        long val = parseUnsignedCounter(raw, field);
        if (val == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be a positive decimal uint64 counter"
            );
        }
        return val;
    }

    public static long parseUnsignedCounter(String raw, String field) {
        if (raw == null || raw.isEmpty() || raw.length() > 20) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be a canonical decimal uint64 string"
            );
        }
        if (raw.length() > 1 && raw.charAt(0) == '0') {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must not have leading zeros"
            );
        }
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (c < '0' || c > '9') {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        field + " contains non-digit character"
                );
            }
        }
        try {
            return Long.parseUnsignedLong(raw);
        } catch (NumberFormatException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " overflows uint64: " + raw,
                    e
            );
        }
    }

    public static void requireExactKeys(Map<String, Object> obj, String context, String... expectedKeys) {
        for (int i = 0; i < expectedKeys.length; i++) {
            String key = expectedKeys[i];
            if (!obj.containsKey(key)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.MISSING_REQUIRED_FIELD,
                        context + " missing required field '" + key + "'"
                );
            }
        }
        for (String actual : obj.keySet()) {
            boolean found = false;
            for (int i = 0; i < expectedKeys.length; i++) {
                if (expectedKeys[i].equals(actual)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.UNEXPECTED_FIELD,
                        context + " contains unexpected field: " + codeOrLength(actual)
                );
            }
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> requireObject(Map<String, Object> parent, String key, String context) {
        Object val = parent.get(key);
        if (!(val instanceof Map)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    context + "." + key + " must be a JSON object"
            );
        }
        return (Map<String, Object>) val;
    }

    public static String requireString(Map<String, Object> parent, String key, String context) {
        Object val = parent.get(key);
        if (!(val instanceof String)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    context + "." + key + " must be a string"
            );
        }
        return (String) val;
    }

    public static String optionalNullableString(Map<String, Object> parent, String key, String context) {
        if (!parent.containsKey(key)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MISSING_REQUIRED_FIELD,
                    context + " missing required nullable field '" + key + "'"
            );
        }
        Object val = parent.get(key);
        if (val == null) {
            return null;
        }
        if (!(val instanceof String)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    context + "." + key + " must be a string or null"
            );
        }
        return (String) val;
    }

    public static String validateDataId(String raw, String field) {
        validateLowerUuid(raw, field);
        if (QUESTDB_LONG_NULL_UUID.equals(raw)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " cannot be the QuestDB LONG_NULL sentinel UUID"
            );
        }
        return raw;
    }

    public static String validateHex64(String raw, String field) {
        if (raw == null || raw.length() != 64) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be a 64-char lowercase hex SHA-256 digest"
            );
        }
        for (int i = 0; i < 64; i++) {
            char c = raw.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        field + " contains invalid hex character"
                );
            }
        }
        return raw;
    }

    public static String validateLowerUuid(String raw, String field) {
        if (raw == null || raw.length() != 36) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be a 36-char lowercase hyphenated UUID"
            );
        }
        for (int i = 0; i < 36; i++) {
            char c = raw.charAt(i);
            boolean dash = (i == 8 || i == 13 || i == 18 || i == 23);
            if (dash) {
                if (c != '-') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            field + " malformed UUID hyphen position"
                    );
                }
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        field + " must be lowercase hexadecimal UUID"
                );
            }
        }
        return raw;
    }

    public static String validateOperationId(String raw, String field) {
        if (raw == null || raw.isEmpty() || raw.length() > 128 || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be 1..=128 printable ASCII bytes without whitespace"
            );
        }
        return raw;
    }

    public static String validateClusterName(String raw, String field) {
        if (raw == null || raw.isEmpty() || raw.length() > 256 || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must be 1..=256 printable ASCII bytes without whitespace"
            );
        }
        return raw;
    }

    public static String validateStorageNamespace(String raw, String field) {
        if (raw == null || raw.length() != 71 || !raw.startsWith("sha256:")) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    field + " must have format sha256:<64 lowercase hex>"
            );
        }
        validateHex64(raw.substring(7), field);
        return raw;
    }

    public static String validateStreamId(String raw) {
        if (raw == null || raw.isEmpty() || raw.length() > 128 || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.STREAM_ID_INVALID,
                    "stream_id must be 1..=128 printable ASCII bytes without whitespace"
            );
        }
        return raw;
    }

    /**
     * What an error text shows of {@code raw}, which the peer sent and which can echo a configured value.
     */
    static String codeOrLength(String raw) {
        return isCode(raw) ? raw : "a text of " + raw.length() + " characters, not shown";
    }

    /**
     * Whether {@code raw} can be a code of the protocol; an empty text shows nothing and passes.
     */
    static boolean isCode(String raw) {
        if (raw.length() > MAX_CODE_LENGTH) {
            return false;
        }
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
                return false;
            }
        }
        return true;
    }

    private static String decodeStrictUtf8(byte[] bytes) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            CharBuffer chars = decoder.decode(ByteBuffer.wrap(bytes));
            return chars.toString();
        } catch (CharacterCodingException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "input is not valid UTF-8",
                    e
            );
        }
    }

    private static void writeCanonical(Object value, StringBuilder sb) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof Boolean) {
            sb.append(((Boolean) value).booleanValue() ? "true" : "false");
        } else if (value instanceof Long || value instanceof Integer) {
            sb.append(value.toString());
        } else if (value instanceof String) {
            writeCanonicalString((String) value, sb);
        } else if (value instanceof List) {
            List<?> list = (List<?>) value;
            sb.append('[');
            for (int i = 0, n = list.size(); i < n; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                writeCanonical(list.get(i), sb);
            }
            sb.append(']');
        } else if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) value;
            List<String> keys = new ArrayList<String>(map.keySet());
            Collections.sort(keys);
            sb.append('{');
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                String k = keys.get(i);
                writeCanonicalString(k, sb);
                sb.append(':');
                writeCanonical(map.get(k), sb);
            }
            sb.append('}');
        } else {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "unsupported JSON value type: " + value.getClass().getName()
            );
        }
    }

    private static void writeCanonicalString(String s, StringBuilder sb) {
        sb.append('"');
        for (int i = 0, n = s.length(); i < n; i++) {
            char c = s.charAt(i);
            if (c > 0x7F) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "non-ASCII character is forbidden in canonical mc/1 JSON"
                );
            }
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\b':
                    sb.append("\\b");
                    break;
                case '\f':
                    sb.append("\\f");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append("\\u00");
                        sb.append(hexDigit((c >> 4) & 0xF));
                        sb.append(hexDigit(c & 0xF));
                    } else {
                        sb.append(c);
                    }
                    break;
            }
        }
        sb.append('"');
    }

    private static char hexDigit(int nibble) {
        return (char) (nibble < 10 ? ('0' + nibble) : ('a' + (nibble - 10)));
    }

    private static final class Parser {
        private final int len;
        private final int maxDepth;
        private final String s;
        private int pos;

        private Parser(String s, int maxDepth) {
            this.s = s;
            this.len = s.length();
            this.maxDepth = maxDepth;
        }

        private Object parseValue(int depth) {
            if (depth > maxDepth) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "JSON nesting depth exceeds " + maxDepth
                );
            }
            skipWhitespace();
            if (pos >= len) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "unexpected end of JSON input"
                );
            }
            char c = s.charAt(pos);
            switch (c) {
                case '{':
                    return parseObject(depth + 1);
                case '[':
                    return parseArray(depth + 1);
                case '"':
                    return parseString();
                case 't':
                    expectLiteral("true");
                    return Boolean.TRUE;
                case 'f':
                    expectLiteral("false");
                    return Boolean.FALSE;
                case 'n':
                    expectLiteral("null");
                    return null;
                default:
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        return parseInteger();
                    }
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "unexpected JSON token at offset " + pos
                    );
            }
        }

        private Map<String, Object> parseObject(int depth) {
            if (depth > maxDepth) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "JSON nesting depth exceeds " + maxDepth
                );
            }
            pos++; // '{'
            skipWhitespace();
            Map<String, Object> map = new LinkedHashMap<String, Object>();
            if (pos < len && s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                if (pos >= len || s.charAt(pos) != '"') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "expected string key in JSON object at offset " + pos
                    );
                }
                String key = parseString();
                if (map.containsKey(key)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.DUPLICATE_JSON_KEY,
                            "duplicate JSON object key: " + codeOrLength(key)
                    );
                }
                skipWhitespace();
                if (pos >= len || s.charAt(pos) != ':') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "expected ':' after JSON object key at offset " + pos
                    );
                }
                pos++;
                Object val = parseValue(depth);
                map.put(key, val);
                skipWhitespace();
                if (pos >= len) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "unterminated JSON object"
                    );
                }
                char sep = s.charAt(pos++);
                if (sep == '}') {
                    return map;
                }
                if (sep != ',') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "expected ',' or '}' in JSON object at offset " + (pos - 1)
                    );
                }
            }
        }

        private List<Object> parseArray(int depth) {
            if (depth > maxDepth) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "JSON nesting depth exceeds " + maxDepth
                );
            }
            pos++; // '['
            skipWhitespace();
            List<Object> list = new ArrayList<Object>();
            if (pos < len && s.charAt(pos) == ']') {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue(depth));
                skipWhitespace();
                if (pos >= len) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "unterminated JSON array"
                    );
                }
                char sep = s.charAt(pos++);
                if (sep == ']') {
                    return list;
                }
                if (sep != ',') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "expected ',' or ']' in JSON array at offset " + (pos - 1)
                    );
                }
            }
        }

        private String parseString() {
            pos++; // '"'
            StringBuilder out = new StringBuilder();
            while (pos < len) {
                char c = s.charAt(pos++);
                if (c == '"') {
                    return out.toString();
                }
                if (c < 0x20) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "unescaped control character in JSON string"
                    );
                }
                if (c == '\\') {
                    if (pos >= len) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.INVALID_JSON,
                                "unterminated escape in JSON string"
                        );
                    }
                    char esc = s.charAt(pos++);
                    switch (esc) {
                        case '"':
                            out.append('"');
                            break;
                        case '\\':
                            out.append('\\');
                            break;
                        case '/':
                            out.append('/');
                            break;
                        case 'b':
                            out.append('\b');
                            break;
                        case 'f':
                            out.append('\f');
                            break;
                        case 'n':
                            out.append('\n');
                            break;
                        case 'r':
                            out.append('\r');
                            break;
                        case 't':
                            out.append('\t');
                            break;
                        case 'u':
                            if (pos + 4 > len) {
                                throw new ManagedProtocolException(
                                        ManagedProtocolException.Kind.INVALID_JSON,
                                        "truncated \\u escape in JSON string"
                                );
                            }
                            int code = parseHex4(s, pos);
                            pos += 4;
                            if (Character.isHighSurrogate((char) code)) {
                                if (pos + 6 > len || s.charAt(pos) != '\\' || s.charAt(pos + 1) != 'u') {
                                    throw new ManagedProtocolException(
                                            ManagedProtocolException.Kind.INVALID_JSON,
                                            "unpaired high surrogate in JSON string"
                                    );
                                }
                                int low = parseHex4(s, pos + 2);
                                pos += 6;
                                if (!Character.isLowSurrogate((char) low)) {
                                    throw new ManagedProtocolException(
                                            ManagedProtocolException.Kind.INVALID_JSON,
                                            "invalid low surrogate in JSON string"
                                    );
                                }
                                out.append((char) code);
                                out.append((char) low);
                            } else if (Character.isLowSurrogate((char) code)) {
                                throw new ManagedProtocolException(
                                        ManagedProtocolException.Kind.INVALID_JSON,
                                        "unexpected low surrogate in JSON string"
                                );
                            } else {
                                out.append((char) code);
                            }
                            break;
                        default:
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.INVALID_JSON,
                                    "invalid JSON string escape '\\" + esc + "'"
                            );
                    }
                } else {
                    out.append(c);
                }
            }
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "unterminated JSON string"
            );
        }

        private Long parseInteger() {
            int start = pos;
            if (s.charAt(pos) == '-') {
                pos++;
                if (pos >= len) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "dangling '-' in JSON number"
                    );
                }
            }
            if (s.charAt(pos) == '0') {
                pos++;
                if (pos < len && s.charAt(pos) >= '0' && s.charAt(pos) <= '9') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "leading zero in JSON number"
                    );
                }
            } else if (s.charAt(pos) >= '1' && s.charAt(pos) <= '9') {
                while (pos < len && s.charAt(pos) >= '0' && s.charAt(pos) <= '9') {
                    pos++;
                }
            } else {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "invalid JSON number"
                );
            }
            if (pos < len) {
                char next = s.charAt(pos);
                if (next == '.' || next == 'e' || next == 'E') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.FLOAT_NOT_ALLOWED,
                            "floating-point numbers are forbidden in mc/1 JSON"
                    );
                }
            }
            String num = s.substring(start, pos);
            try {
                return Long.valueOf(Long.parseLong(num));
            } catch (NumberFormatException e) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "JSON integer out of signed 64-bit range"
                );
            }
        }

        private void expectLiteral(String literal) {
            if (!s.regionMatches(pos, literal, 0, literal.length())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "expected '" + literal + "' at offset " + pos
                );
            }
            pos += literal.length();
        }

        private void skipWhitespace() {
            while (pos < len) {
                char c = s.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private static int parseHex4(String s, int offset) {
            int val = 0;
            for (int i = 0; i < 4; i++) {
                char c = s.charAt(offset + i);
                int digit;
                if (c >= '0' && c <= '9') {
                    digit = c - '0';
                } else if (c >= 'a' && c <= 'f') {
                    digit = 10 + (c - 'a');
                } else if (c >= 'A' && c <= 'F') {
                    digit = 10 + (c - 'A');
                } else {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "invalid hex digit in \\u escape"
                    );
                }
                val = (val << 4) | digit;
            }
            return val;
        }
    }
}
