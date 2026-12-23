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

import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import io.questdb.client.impl.ConfStringParser;
import io.questdb.client.std.Chars;
import io.questdb.client.std.str.StringSink;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Strict parser for the symmetric {@code wss::} QWP managed discovery connect string,
 * matching {@code managed_types::DiscoveryConnectConfig} ({@code docs/managed-registration-contract.md} §2.1 &amp; §2.3):
 * <pre>
 * wss::addr=coord-1.prod:9012,coord-2.prod:9012,coord-3.prod:9012;cluster=prod;authority=&lt;uuid&gt;;tls_roots=/etc/qdb/disc-ca.pem;tls_cert=/etc/qdb/client.pem;tls_key=/etc/qdb/client.key;[identity=&lt;san&gt;;][stale_after_ms=30000;]
 * </pre>
 */
public final class DiscoveryConnectConfig {

    public static final String CONNECT_SCHEME = "wss";
    public static final long DEFAULT_STALE_AFTER_MS = 30_000L;
    public static final int MAX_CLUSTER_BYTES = 256;
    public static final int MAX_CONNECT_STRING_BYTES = 4_096;
    public static final int MAX_COORDINATOR_ADDRS = 16;
    public static final int MAX_FILE_PATH_BYTES = 1_024;
    public static final int MAX_IDENTITY_BYTES = 256;
    public static final long MAX_STALE_AFTER_MS = 3_600_000L;

    private static final String[] DISCOVERY_EXCLUSIVE_KEYS = {
            "authority",
            "cluster",
            "identity",
            "stale_after_ms",
            "tls_cert",
            "tls_key"
    };

    /**
     * The longest option name of this client. A key in hex has 64 characters or more and can pass for a name.
     */
    private static final int MAX_SHOWN_NAME_LENGTH = 45;

    private final List<HostPort> addrs;
    private final String authority;
    private final String cluster;
    private final String identity;
    private final Long staleAfterMs;
    private final String tlsCert;
    private final String tlsKey;
    private final String tlsRoots;

    private DiscoveryConnectConfig(
            List<HostPort> addrs,
            String cluster,
            String authority,
            String tlsRoots,
            String tlsCert,
            String tlsKey,
            String identity,
            Long staleAfterMs
    ) {
        this.addrs = Collections.unmodifiableList(addrs);
        this.cluster = cluster;
        this.authority = authority;
        this.tlsRoots = tlsRoots;
        this.tlsCert = tlsCert;
        this.tlsKey = tlsKey;
        this.identity = identity;
        this.staleAfterMs = staleAfterMs;
    }

    /**
     * Tells a managed discovery connect string from a direct one. A string is managed when it
     * has {@code cluster} or {@code authority} and at least two different discovery-only keys,
     * whatever its scheme. With fewer it is an ordinary string with a stray key, and the
     * ordinary parser names that key.
     * <p>
     * With a control character after the scheme one discovery-only key is enough: the ordinary
     * parser quotes the value that holds the character, and that value may be a private key. It
     * quotes no value when the scheme itself is broken.
     */
    public static boolean looksLikeDiscoveryConnectString(CharSequence raw) {
        if (raw == null) {
            return false;
        }
        if (indexOfControlCharacter(raw) >= 0) {
            return hasDiscoveryKeyAmongControlCharacters(raw.toString());
        }
        boolean hasClusterOrAuthority = false;
        int seenKeys = 0;
        StringSink sink = new StringSink();
        int pos = ConfStringParser.of(raw, sink);
        while (ConfStringParser.hasNext(raw, pos)) {
            // At the first malformed pair the parser returns -1, which ends the loop.
            pos = ConfStringParser.nextKey(raw, pos, sink);
            for (int k = 0; k < DISCOVERY_EXCLUSIVE_KEYS.length; k++) {
                if (Chars.equals(DISCOVERY_EXCLUSIVE_KEYS[k], sink)) {
                    seenKeys |= 1 << k;
                    hasClusterOrAuthority |= Chars.equals("cluster", sink) || Chars.equals("authority", sink);
                }
            }
            pos = ConfStringParser.value(raw, pos, sink);
        }
        return hasClusterOrAuthority && Integer.bitCount(seenKeys) >= 2;
    }

    /**
     * Strictly parses a {@code wss::} managed discovery connect string.
     *
     * @throws ManagedDiscoveryConfigException on any syntax, bounds, scheme, secret, or key violation
     */
    public static DiscoveryConnectConfig parse(CharSequence rawSeq) {
        if (rawSeq == null || rawSeq.length() == 0) {
            throw new ManagedDiscoveryConfigException(ErrorKind.EMPTY, "connect string is empty");
        }
        String raw = rawSeq.toString();
        if (raw.getBytes(StandardCharsets.UTF_8).length > MAX_CONNECT_STRING_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.TOO_LONG,
                    "connect string exceeds " + MAX_CONNECT_STRING_BYTES + " bytes"
            );
        }
        int control = indexOfControlCharacter(raw);
        if (control >= 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONTROL_CHARACTER,
                    "control character is forbidden in connect string, at position " + control
            );
        }

        int sep = raw.indexOf("::");
        if (sep < 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_SCHEME,
                    "missing '<scheme>::' prefix"
            );
        }
        String scheme = raw.substring(0, sep);
        String body = raw.substring(sep + 2);
        if (!isValidScheme(scheme)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SCHEME,
                    "invalid scheme syntax"
            );
        }
        if (body.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SYNTAX,
                    "malformed attribute syntax: missing attributes after '::'"
            );
        }

        Map<String, String> attrs = parseAttributes(body, sep + 2);
        if (!CONNECT_SCHEME.equals(scheme)) {
            boolean isShown = scheme.length() <= MAX_SHOWN_NAME_LENGTH;
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNSUPPORTED_SCHEME,
                    isShown ? scheme : null,
                    "unsupported scheme" + (isShown ? " '" + scheme + '\'' : "") + " (expected '" + CONNECT_SCHEME + "')"
            );
        }

        rejectInlinePem(attrs);

        List<HostPort> addrs = parseAddrList(takeRequired(attrs, "addr"));
        String cluster = validateCluster(takeRequired(attrs, "cluster"));
        String authority = validateStrictLowerUuid(
                takeRequired(attrs, "authority"),
                ErrorKind.INVALID_AUTHORITY,
                "invalid authority UUID (expected lower-case hex digits in groups of 8-4-4-4-12)"
        );
        String tlsRoots = validateFilePath("tls_roots", takeRequired(attrs, "tls_roots"));
        String tlsCert = validateFilePath("tls_cert", takeRequired(attrs, "tls_cert"));
        String tlsKey = validateFilePath("tls_key", takeRequired(attrs, "tls_key"));

        String rawIdentity = attrs.remove("identity");
        String identity = rawIdentity != null ? validateIdentity(rawIdentity) : null;

        String rawStale = attrs.remove("stale_after_ms");
        Long staleAfterMs = rawStale != null ? parseStaleAfterMs(rawStale) : null;

        if (!attrs.isEmpty()) {
            String unknown = attrs.keySet().iterator().next();
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNKNOWN_KEY,
                    unknown,
                    "unknown key '" + unknown + "'"
            );
        }

        return new DiscoveryConnectConfig(
                addrs,
                cluster,
                authority,
                tlsRoots,
                tlsCert,
                tlsKey,
                identity,
                staleAfterMs
        );
    }

    public List<HostPort> addrs() {
        return addrs;
    }

    public String authority() {
        return authority;
    }

    public String cluster() {
        return cluster;
    }

    public long effectiveStaleAfterMs() {
        return staleAfterMs != null ? staleAfterMs.longValue() : DEFAULT_STALE_AFTER_MS;
    }

    public String identity() {
        return identity;
    }

    public Long staleAfterMs() {
        return staleAfterMs;
    }

    public String tlsCert() {
        return tlsCert;
    }

    public String tlsKey() {
        return tlsKey;
    }

    public String tlsRoots() {
        return tlsRoots;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DiscoveryConnectConfig)) {
            return false;
        }
        DiscoveryConnectConfig that = (DiscoveryConnectConfig) o;
        return addrs.equals(that.addrs)
                && cluster.equals(that.cluster)
                && authority.equals(that.authority)
                && tlsRoots.equals(that.tlsRoots)
                && tlsCert.equals(that.tlsCert)
                && tlsKey.equals(that.tlsKey)
                && Objects.equals(identity, that.identity)
                && Objects.equals(staleAfterMs, that.staleAfterMs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(addrs, cluster, authority, tlsRoots, tlsCert, tlsKey, identity, staleAfterMs);
    }

    /**
     * Leaves out the options whose value can be a key given in place of a path or a name.
     */
    @Override
    public String toString() {
        return "DiscoveryConnectConfig{"
                + "addrs=" + addrs
                + ", authority='" + authority + '\''
                + ", staleAfterMs=" + staleAfterMs
                + '}';
    }

    static boolean isAsciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    static boolean isAsciiLower(char c) {
        return c >= 'a' && c <= 'z';
    }

    static boolean isPrintableAsciiNoWs(String s) {
        for (int i = 0, n = s.length(); i < n; i++) {
            char c = s.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    static String validateStrictLowerUuid(String raw, ErrorKind kind, String message) {
        if (raw == null || raw.length() != 36) {
            throw new ManagedDiscoveryConfigException(kind, message);
        }
        for (int i = 0; i < 36; i++) {
            char c = raw.charAt(i);
            boolean dash = i == 8 || i == 13 || i == 18 || i == 23;
            if (dash) {
                if (c != '-') {
                    throw new ManagedDiscoveryConfigException(kind, message);
                }
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                throw new ManagedDiscoveryConfigException(kind, message);
            }
        }
        return raw;
    }

    /**
     * Looks past what stops a parser: control characters and broken names.
     */
    private static boolean hasDiscoveryKeyAmongControlCharacters(String raw) {
        int n = raw.length();
        int pos = ConfStringParser.of(raw, new StringSink());
        while (pos >= 0 && pos < n) {
            int nameStart = pos;
            while (pos < n && raw.charAt(pos) != '=' && raw.charAt(pos) != ';') {
                pos++;
            }
            String name = raw.substring(nameStart, pos).replaceAll("[\\x00-\\x1F\\x7F-\\x9F]", "").trim();
            if (Arrays.asList(DISCOVERY_EXCLUSIVE_KEYS).contains(name)) {
                return true;
            }
            if (pos < n && raw.charAt(pos) == '=') {
                pos++;
                // Two semicolons are an escaped one.
                while (pos < n && (raw.charAt(pos) != ';' || (++pos < n && raw.charAt(pos) == ';'))) {
                    pos++;
                }
            } else {
                pos++;
            }
        }
        return false;
    }

    private static boolean hasLeadingOrTrailingWhitespace(String val) {
        if (val.isEmpty()) {
            return false;
        }
        int first = val.codePointAt(0);
        int last = val.codePointBefore(val.length());
        return Character.isWhitespace(first) || first <= 0x20
                || Character.isWhitespace(last) || last <= 0x20;
    }

    /**
     * Finds the characters that {@link ConfStringParser} refuses in a value.
     */
    private static int indexOfControlCharacter(CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            char c = text.charAt(i);
            if (c < 0x20 || (c >= 0x7F && c <= 0x9F)) {
                return i;
            }
        }
        return -1;
    }

    private static ManagedDiscoveryConfigException invalidStaleAfterMs() {
        return new ManagedDiscoveryConfigException(
                ErrorKind.INVALID_STALE_AFTER_MS,
                "stale_after_ms",
                "invalid stale_after_ms value (expected 1..=" + MAX_STALE_AFTER_MS + ", only digits, no zero in front)"
        );
    }

    private static boolean isValidDnsHostname(String host) {
        if (host.isEmpty() || host.length() > 253 || host.charAt(0) == '.' || host.charAt(host.length() - 1) == '.') {
            return false;
        }
        int start = 0;
        String lastLabel = "";
        int len = host.length();
        while (start <= len) {
            int dot = host.indexOf('.', start);
            int end = dot < 0 ? len : dot;
            int labelLen = end - start;
            if (labelLen == 0 || labelLen > 63) {
                return false;
            }
            char first = host.charAt(start);
            char last = host.charAt(end - 1);
            if (first == '-' || last == '-') {
                return false;
            }
            for (int i = start; i < end; i++) {
                char c = host.charAt(i);
                if (!isAsciiLower(c) && !isAsciiDigit(c) && c != '-') {
                    return false;
                }
            }
            lastLabel = host.substring(start, end);
            if (dot < 0) {
                break;
            }
            start = dot + 1;
        }
        boolean allDigits = true;
        for (int i = 0, n = lastLabel.length(); i < n; i++) {
            if (!isAsciiDigit(lastLabel.charAt(i))) {
                allDigits = false;
                break;
            }
        }
        return !allDigits;
    }

    private static boolean isValidScheme(String scheme) {
        if (scheme.isEmpty() || !isAsciiLower(scheme.charAt(0))) {
            return false;
        }
        for (int i = 1, n = scheme.length(); i < n; i++) {
            char c = scheme.charAt(i);
            if (!isAsciiLower(c) && !isAsciiDigit(c)) {
                return false;
            }
        }
        return true;
    }

    private static List<HostPort> parseAddrList(String raw) {
        List<HostPort> out = new ArrayList<>();
        int start = 0;
        int len = raw.length();
        while (true) {
            int comma = raw.indexOf(',', start);
            String part = comma < 0 ? raw.substring(start) : raw.substring(start, comma);
            if (part.isEmpty()) {
                throw HostPort.invalidAddr(out.size() + 1);
            }
            if (out.size() >= MAX_COORDINATOR_ADDRS) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.TOO_MANY_ADDRS,
                        "too many coordinator addresses (max " + MAX_COORDINATOR_ADDRS + ")"
                );
            }
            out.add(HostPort.parse(part, out.size() + 1));
            if (comma < 0) {
                break;
            }
            start = comma + 1;
        }
        return out;
    }

    private static Map<String, String> parseAttributes(String body, int bodyStart) {
        Map<String, String> attrs = new TreeMap<>();
        int len = body.length();
        int i = 0;
        while (i < len) {
            int keyStart = i;
            while (i < len && body.charAt(i) != '=') {
                if (body.charAt(i) == ';') {
                    throw new ManagedDiscoveryConfigException(
                            ErrorKind.INVALID_SYNTAX,
                            "malformed attribute syntax: unexpected ';' before '=' in attribute key"
                    );
                }
                i++;
            }
            if (i >= len) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        "malformed attribute syntax: missing '=' in attribute segment"
                );
            }
            String key = body.substring(keyStart, i);
            if (!isValidKey(key)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        "malformed attribute syntax: attribute key must match [a-z][a-z0-9_]*"
                );
            }
            if (key.length() > MAX_SHOWN_NAME_LENGTH) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.UNKNOWN_KEY,
                        "unknown key at position " + (bodyStart + keyStart) + ": its name of " + key.length()
                                + " characters is not shown, it may be a secret"
                );
            }
            i++; // skip '='

            StringBuilder val = new StringBuilder();
            int chunkStart = i;
            while (i < len) {
                if (body.charAt(i) == ';') {
                    if (i + 1 < len && body.charAt(i + 1) == ';') {
                        val.append(body, chunkStart, i);
                        val.append(';');
                        i += 2;
                        chunkStart = i;
                    } else {
                        val.append(body, chunkStart, i);
                        i++;
                        chunkStart = i;
                        break;
                    }
                } else {
                    i++;
                }
            }
            if (chunkStart < i) {
                val.append(body, chunkStart, i);
            }

            String decoded = val.toString();
            if (decoded.isEmpty()) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.EMPTY_VALUE,
                        key,
                        "empty value for key '" + key + "'"
                );
            }
            if (hasLeadingOrTrailingWhitespace(decoded)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        key,
                        "malformed attribute syntax: leading or trailing whitespace in attribute value is forbidden"
                );
            }
            if (attrs.put(key, decoded) != null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.DUPLICATE_KEY,
                        key,
                        "duplicate key '" + key + "'"
                );
            }
        }
        return attrs;
    }

    private static boolean isValidKey(String key) {
        if (key.isEmpty() || !isAsciiLower(key.charAt(0))) {
            return false;
        }
        for (int i = 1, n = key.length(); i < n; i++) {
            char c = key.charAt(i);
            if (!isAsciiLower(c) && !isAsciiDigit(c) && c != '_') {
                return false;
            }
        }
        return true;
    }

    private static int parseNonZeroPort(String raw) {
        if (raw.isEmpty() || (raw.length() > 1 && raw.charAt(0) == '0') || raw.length() > 5) {
            return -1;
        }
        int port = 0;
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (!isAsciiDigit(c)) {
                return -1;
            }
            port = port * 10 + (c - '0');
        }
        if (port <= 0 || port > 65535) {
            return -1;
        }
        return port;
    }

    private static Long parseStaleAfterMs(String raw) {
        if (raw.isEmpty() || (raw.length() > 1 && raw.charAt(0) == '0') || raw.length() > 20) {
            throw invalidStaleAfterMs();
        }
        for (int i = 0, n = raw.length(); i < n; i++) {
            if (!isAsciiDigit(raw.charAt(i))) {
                throw invalidStaleAfterMs();
            }
        }
        long parsed;
        try {
            parsed = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw invalidStaleAfterMs();
        }
        if (parsed <= 0L || parsed > MAX_STALE_AFTER_MS) {
            throw invalidStaleAfterMs();
        }
        return Long.valueOf(parsed);
    }

    private static String parseStrictIpv4(String host) {
        int dots = 0;
        int start = 0;
        int len = host.length();
        int[] octets = new int[4];
        while (true) {
            int dot = host.indexOf('.', start);
            String seg = dot < 0 ? host.substring(start) : host.substring(start, dot);
            if (seg.isEmpty() || seg.length() > 3 || (seg.length() > 1 && seg.charAt(0) == '0')) {
                return null;
            }
            int val = 0;
            for (int i = 0, n = seg.length(); i < n; i++) {
                char c = seg.charAt(i);
                if (!isAsciiDigit(c)) {
                    return null;
                }
                val = val * 10 + (c - '0');
            }
            if (val > 255 || dots > 3) {
                return null;
            }
            octets[dots] = val;
            if (dot < 0) {
                break;
            }
            dots++;
            start = dot + 1;
        }
        if (dots != 3) {
            return null;
        }
        return octets[0] + "." + octets[1] + "." + octets[2] + "." + octets[3];
    }

    private static String parseStrictIpv6(String raw) {
        if (raw.isEmpty() || raw.indexOf('%') >= 0) {
            return null;
        }
        boolean hasColon = false;
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (c == ':') {
                hasColon = true;
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == '.')) {
                return null;
            }
        }
        if (!hasColon) {
            return null;
        }
        try {
            // Bracketed literal forces InetAddress.getByName to parse strictly without DNS lookup.
            InetAddress addr = InetAddress.getByName("[" + raw + "]");
            if (!(addr instanceof Inet6Address)) {
                return null;
            }
            return canonicalIpv6(addr.getAddress());
        } catch (Exception e) {
            return null;
        }
    }

    private static String canonicalIpv6(byte[] bytes) {
        // RFC 5952 canonical compressed lowercase IPv6 representation (matches Rust Ipv6Addr::to_string).
        int[] groups = new int[8];
        for (int i = 0; i < 8; i++) {
            groups[i] = ((bytes[i * 2] & 0xFF) << 8) | (bytes[i * 2 + 1] & 0xFF);
        }
        // IPv4-mapped ::ffff:a.b.c.d
        if (groups[0] == 0 && groups[1] == 0 && groups[2] == 0 && groups[3] == 0
                && groups[4] == 0 && groups[5] == 0xFFFF) {
            return "::ffff:" + (bytes[12] & 0xFF) + "." + (bytes[13] & 0xFF)
                    + "." + (bytes[14] & 0xFF) + "." + (bytes[15] & 0xFF);
        }
        int bestStart = -1;
        int bestLen = 0;
        int curStart = -1;
        int curLen = 0;
        for (int i = 0; i < 8; i++) {
            if (groups[i] == 0) {
                if (curStart < 0) {
                    curStart = i;
                    curLen = 1;
                } else {
                    curLen++;
                }
                if (curLen > bestLen) {
                    bestStart = curStart;
                    bestLen = curLen;
                }
            } else {
                curStart = -1;
                curLen = 0;
            }
        }
        if (bestLen < 2) {
            bestStart = -1;
            bestLen = 0;
        }
        StringBuilder sb = new StringBuilder(39);
        for (int i = 0; i < 8; i++) {
            if (i == bestStart) {
                sb.append("::");
                i += bestLen - 1;
                continue;
            }
            if (i > 0 && !(bestStart >= 0 && i == bestStart + bestLen)) {
                sb.append(':');
            }
            sb.append(Integer.toHexString(groups[i]));
        }
        return sb.toString();
    }

    private static void rejectInlinePem(Map<String, String> attrs) {
        for (Map.Entry<String, String> e : attrs.entrySet()) {
            String v = e.getValue();
            if (v.contains("-----BEGIN") || v.contains("-----END")) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INLINE_SECRET_FORBIDDEN,
                        e.getKey(),
                        "inline secret or PEM material is forbidden in key '" + e.getKey() + "'; tls_roots, tls_cert and tls_key take file paths"
                );
            }
        }
    }

    private static String takeRequired(Map<String, String> attrs, String key) {
        String v = attrs.remove(key);
        if (v == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_REQUIRED_KEY,
                    key,
                    "missing required key '" + key + "'"
            );
        }
        return v;
    }

    private static String validateCluster(String raw) {
        if (raw.isEmpty() || raw.length() > MAX_CLUSTER_BYTES || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_CLUSTER,
                    "cluster",
                    "invalid cluster name"
            );
        }
        return raw;
    }

    private static String validateFilePath(String key, String raw) {
        byte[] bytes = raw.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > MAX_FILE_PATH_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_PATH,
                    key,
                    "invalid path for key '" + key + "': path length must be 1..=" + MAX_FILE_PATH_BYTES + " bytes"
            );
        }
        for (int i = 0; i < bytes.length; i++) {
            int b = bytes[i] & 0xFF;
            if (b < 0x20 || b == 0x7F) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_PATH,
                        key,
                        "invalid path for key '" + key + "': control byte forbidden in path"
                );
            }
        }
        return raw;
    }

    private static String validateIdentity(String raw) {
        if (raw.isEmpty() || raw.length() > MAX_IDENTITY_BYTES || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_IDENTITY,
                    "identity",
                    "invalid identity for key 'identity'"
            );
        }
        return raw;
    }

    /**
     * Validated {@code host:port} or {@code [ipv6]:port} coordinator endpoint with nonzero port.
     */
    public static final class HostPort {
        private final String host;
        private final int port;

        private HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }

        public static HostPort parse(String raw) {
            return parse(raw, 1);
        }

        private static HostPort parse(String raw, int entry) {
            if (raw == null || raw.isEmpty()) {
                throw invalidAddr(entry);
            }
            for (int i = 0, n = raw.length(); i < n; i++) {
                char c = raw.charAt(i);
                if (c == '/' || c == '?' || c == '#' || c == '@' || c == '\\' || c <= 0x20 || c >= 0x7F) {
                    throw invalidAddr(entry);
                }
            }
            if (raw.charAt(0) == '[') {
                int close = raw.indexOf(']');
                if (close < 0 || close + 2 >= raw.length() || raw.charAt(close + 1) != ':') {
                    throw invalidAddr(entry);
                }
                String ipv6 = parseStrictIpv6(raw.substring(1, close));
                if (ipv6 == null) {
                    throw invalidAddr(entry);
                }
                int port = parseNonZeroPort(raw.substring(close + 2));
                if (port < 0) {
                    throw invalidAddr(entry);
                }
                return new HostPort(ipv6, port);
            }

            int colon = raw.lastIndexOf(':');
            if (colon <= 0 || colon == raw.length() - 1) {
                throw invalidAddr(entry);
            }
            String hostPart = raw.substring(0, colon);
            String portPart = raw.substring(colon + 1);
            if (hostPart.indexOf(':') >= 0 || hostPart.indexOf('[') >= 0 || hostPart.indexOf(']') >= 0) {
                throw invalidAddr(entry);
            }
            int port = parseNonZeroPort(portPart);
            if (port < 0) {
                throw invalidAddr(entry);
            }

            String ipv4 = parseStrictIpv4(hostPart);
            if (ipv4 != null) {
                return new HostPort(ipv4, port);
            }
            String lower = hostPart.toLowerCase(Locale.ROOT);
            if (!isValidDnsHostname(lower)) {
                throw invalidAddr(entry);
            }
            return new HostPort(lower, port);
        }

        private static ManagedDiscoveryConfigException invalidAddr(int entry) {
            return new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_ADDR,
                    "addr",
                    "invalid coordinator address: entry " + entry + " of addr is not host:port or [ipv6]:port;"
                            + " a host is an IPv4 address or a name of up to 253 characters, a name has no dot at either end,"
                            + " each part between dots has 1 to 63 characters a-z, A-Z, 0-9 or '-' and no '-' at either end,"
                            + " and the last part is not a number; an IPv6 address has no zone and is not IPv4-mapped;"
                            + " a port is a number from 1 to 65535, only digits; numbers have no extra zero in front"
            );
        }

        public String host() {
            return host;
        }

        public String hostHeader() {
            return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
        }

        public int port() {
            return port;
        }

        public String canonicalOrigin() {
            return "wss://" + hostHeader() + "/v1/discovery";
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof HostPort)) {
                return false;
            }
            HostPort other = (HostPort) o;
            return port == other.port && host.equals(other.host);
        }

        @Override
        public int hashCode() {
            return Objects.hash(host, port);
        }

        @Override
        public String toString() {
            return hostHeader();
        }
    }
}
