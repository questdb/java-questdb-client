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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import org.junit.Assert;
import org.junit.Test;

import java.util.Random;

/**
 * Exhaustive unit and torture tests for {@link DiscoveryConnectConfig} matching
 * {@code crates/managed-types/tests/locator_and_connect_torture.rs} and
 * {@code docs/managed-registration-contract.md} §2.1 &amp; §2.3.
 */
public class DiscoveryConnectConfigTest {

    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";

    @Test
    public void testValidMinimalAndFullWssConnectStrings() {
        String minimal = "wss::addr=coord-1.prod:9012,coord-2.prod:9012,coord-3.prod:9012;"
                + "cluster=prod;authority=" + AUTH_UUID + ";"
                + "tls_roots=/etc/qdb/disc-ca.pem;tls_cert=/etc/qdb/client.pem;tls_key=/etc/qdb/client.key;";
        DiscoveryConnectConfig cfg = DiscoveryConnectConfig.parse(minimal);
        Assert.assertEquals(3, cfg.addrs().size());
        Assert.assertEquals("coord-1.prod:9012", cfg.addrs().get(0).toString());
        Assert.assertEquals("coord-2.prod:9012", cfg.addrs().get(1).toString());
        Assert.assertEquals("coord-3.prod:9012", cfg.addrs().get(2).toString());
        Assert.assertEquals("prod", cfg.cluster());
        Assert.assertEquals(AUTH_UUID, cfg.authority());
        Assert.assertEquals("/etc/qdb/disc-ca.pem", cfg.tlsRoots());
        Assert.assertEquals("/etc/qdb/client.pem", cfg.tlsCert());
        Assert.assertEquals("/etc/qdb/client.key", cfg.tlsKey());
        Assert.assertNull(cfg.identity());
        Assert.assertNull(cfg.staleAfterMs());
        Assert.assertEquals(DiscoveryConnectConfig.DEFAULT_STALE_AFTER_MS, cfg.effectiveStaleAfterMs());

        // Full config without optional trailing semicolon, uppercase host, IPv6, IPv4, ;; escaping, identity, stale_after_ms.
        String full = "wss::addr=[::1]:9012,127.0.0.1:9013,COORD-3.PROD:9014;"
                + "cluster=prod-eu;authority=" + AUTH_UUID + ";"
                + "tls_roots=/etc/qdb/ca;;1.pem;tls_cert=/etc/qdb/client.pem;tls_key=/etc/qdb/client.key;"
                + "identity=spiffe://prod/qwp-client-1;stale_after_ms=45000";
        DiscoveryConnectConfig fullCfg = DiscoveryConnectConfig.parse(full);
        Assert.assertEquals(3, fullCfg.addrs().size());
        Assert.assertEquals("[::1]:9012", fullCfg.addrs().get(0).toString());
        Assert.assertEquals("::1", fullCfg.addrs().get(0).host());
        Assert.assertEquals(9012, fullCfg.addrs().get(0).port());
        Assert.assertEquals("127.0.0.1:9013", fullCfg.addrs().get(1).toString());
        Assert.assertEquals("coord-3.prod:9014", fullCfg.addrs().get(2).toString());
        Assert.assertEquals("/etc/qdb/ca;1.pem", fullCfg.tlsRoots());
        Assert.assertEquals("spiffe://prod/qwp-client-1", fullCfg.identity());
        Assert.assertEquals(Long.valueOf(45_000L), fullCfg.staleAfterMs());
        Assert.assertEquals(45_000L, fullCfg.effectiveStaleAfterMs());
    }

    @Test
    public void testTripleSemicolonAndEscapingRules() {
        String triple = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";"
                + "tls_roots=/ca;;;tls_cert=/c;tls_key=/k;";
        DiscoveryConnectConfig cfg = DiscoveryConnectConfig.parse(triple);
        Assert.assertEquals("/ca;", cfg.tlsRoots());
        Assert.assertEquals("/c", cfg.tlsCert());
        Assert.assertEquals("/k", cfg.tlsKey());

        // Double semicolon at end of string without trailing separator decodes to literal ';'.
        String endEscaped = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";"
                + "tls_roots=/ca;tls_cert=/c;tls_key=/k;;";
        DiscoveryConnectConfig cfg2 = DiscoveryConnectConfig.parse(endEscaped);
        Assert.assertEquals("/k;", cfg2.tlsKey());

        // Leading semicolon before first key rejected.
        assertFails(
                "wss::;addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_SYNTAX
        );

        // Interior empty segment (two unescaped separators -> wait, `;;` inside a value is escaped,
        // while `k=v; ;k2=v2` has a space key and `;` before `=` after a terminated segment -> invalid syntax).
        assertFails(
                "wss::addr=c1:9012; ;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_SYNTAX
        );
    }

    @Test
    public void testSchemeRejection() {
        String tail = "addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;";
        for (String badScheme : new String[]{"ws", "https", "http", "tcp", "s3"}) {
            ManagedDiscoveryConfigException ex = assertFails(badScheme + "::" + tail, ErrorKind.UNSUPPORTED_SCHEME);
            Assert.assertEquals(badScheme, ex.getDetailKey());
        }

        // Sender.builder must also reject ws:: / https:: / http:: discovery strings fail-closed.
        assertSenderFails("ws::" + tail, ErrorKind.UNSUPPORTED_SCHEME);
        assertSenderFails("https::" + tail, ErrorKind.UNSUPPORTED_SCHEME);
        assertSenderFails("http::" + tail, ErrorKind.UNSUPPORTED_SCHEME);

        assertFails(tail, ErrorKind.MISSING_SCHEME);
        assertFails("WSS::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("1wss::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("wss::", ErrorKind.INVALID_SYNTAX);
        assertFails("", ErrorKind.EMPTY);
        assertFails(null, ErrorKind.EMPTY);
    }

    @Test
    public void testUnknownDuplicateAndMissingKeysRejected() {
        String base = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;";

        ManagedDiscoveryConfigException unk = assertFails(base + "extra_key=1;", ErrorKind.UNKNOWN_KEY);
        Assert.assertEquals("extra_key", unk.getDetailKey());
        assertSenderFails(base + "extra_key=1;", ErrorKind.UNKNOWN_KEY);

        ManagedDiscoveryConfigException dup = assertFails(base + "cluster=prod;", ErrorKind.DUPLICATE_KEY);
        Assert.assertEquals("cluster", dup.getDetailKey());
        assertSenderFails(base + "cluster=prod;", ErrorKind.DUPLICATE_KEY);

        // Missing each required key one at a time.
        assertFails("wss::cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.MISSING_REQUIRED_KEY);
        assertFails("wss::addr=c1:9012;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.MISSING_REQUIRED_KEY);
        assertFails("wss::addr=c1:9012;cluster=prod;tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.MISSING_REQUIRED_KEY);
        assertFails("wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_cert=/c;tls_key=/k;",
                ErrorKind.MISSING_REQUIRED_KEY);
        assertFails("wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_key=/k;",
                ErrorKind.MISSING_REQUIRED_KEY);
        assertFails("wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;",
                ErrorKind.MISSING_REQUIRED_KEY);

        // Empty value rejected.
        assertFails("wss::addr=c1:9012;cluster=;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.EMPTY_VALUE);
    }

    @Test
    public void testInlinePemSecretsRejected() {
        String[] pemPayloads = {
                "-----BEGIN PRIVATE KEY-----MIIB...",
                "-----BEGIN RSA PRIVATE KEY-----abc",
                "-----BEGIN CERTIFICATE-----xyz",
                "foo-----END PRIVATE KEY-----bar"
        };
        for (int i = 0; i < pemPayloads.length; i++) {
            String raw = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                    + ";tls_roots=/ca;tls_cert=/c;tls_key=" + pemPayloads[i] + ";";
            ManagedDiscoveryConfigException ex = assertFails(raw, ErrorKind.INLINE_SECRET_FORBIDDEN);
            Assert.assertEquals("tls_key", ex.getDetailKey());
            assertSenderFails(raw, ErrorKind.INLINE_SECRET_FORBIDDEN);
        }
    }

    @Test
    public void testLengthControlCharAndWhitespaceBoundaries() {
        // Exact 4096 bytes allowed (with multi-path under 1024 each).
        StringBuilder pad = new StringBuilder();
        for (int i = 0; i < DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES; i++) {
            pad.append('a');
        }
        String oversized = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/" + pad + ";tls_cert=/c;tls_key=/k;";
        assertFails(oversized, ErrorKind.TOO_LONG);

        // Exact 4096 bytes using valid paths <= 1024 bytes.
        String p900 = repeat('a', 900);
        String p900b = repeat('b', 900);
        String p900c = repeat('c', 900);
        StringBuilder addrsBuilder = new StringBuilder();
        for (int i = 1; i <= 16; i++) {
            if (i > 1) {
                addrsBuilder.append(',');
            }
            addrsBuilder.append("coord-node-").append(i).append(".very-long-domain-name.internal:9012");
        }
        String base4096 = "wss::addr=" + addrsBuilder + ";cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/" + p900 + ";tls_cert=/" + p900b + ";tls_key=/" + p900c + ";identity=";
        int remaining = DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES - base4096.length() - 1;
        // Spread extra padding across tls_roots/tls_cert/tls_key/identity so every individual field stays within its own cap.
        int extraRoots = Math.min(100, remaining);
        remaining -= extraRoots;
        int extraCert = Math.min(100, remaining);
        remaining -= extraCert;
        int extraKey = Math.min(100, remaining);
        remaining -= extraKey;
        Assert.assertTrue("expected remaining in 1..256, got " + remaining, remaining >= 1 && remaining <= 256);
        String exact4096 = "wss::addr=" + addrsBuilder + ";cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/" + p900 + repeat('r', extraRoots)
                + ";tls_cert=/" + p900b + repeat('t', extraCert)
                + ";tls_key=/" + p900c + repeat('k', extraKey)
                + ";identity=" + repeat('x', remaining) + ";";
        Assert.assertEquals(DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES, exact4096.length());
        DiscoveryConnectConfig parsed4096 = DiscoveryConnectConfig.parse(exact4096);
        Assert.assertEquals(16, parsed4096.addrs().size());

        // 4097 bytes rejected.
        String exact4097 = "wss::addr=" + addrsBuilder + ";cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/" + p900 + repeat('r', extraRoots)
                + ";tls_cert=/" + p900b + repeat('t', extraCert)
                + ";tls_key=/" + p900c + repeat('k', extraKey)
                + ";identity=" + repeat('x', remaining + 1) + ";";
        Assert.assertEquals(DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES + 1, exact4097.length());
        assertFails(exact4097, ErrorKind.TOO_LONG);

        // Control bytes rejected.
        String[] badControls = {"\0", "\n", "\r", "\t", "\u001f", "\u007f"};
        for (int i = 0; i < badControls.length; i++) {
            String s = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                    + ";tls_roots=/ca" + badControls[i] + ";tls_cert=/c;tls_key=/k;";
            assertFails(s, ErrorKind.CONTROL_CHARACTER);
        }

        // Leading/trailing whitespace on values and keys rejected.
        assertFails(
                "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots= /ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_SYNTAX
        );
        assertFails(
                "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca ;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_SYNTAX
        );
        assertFails(
                "wss:: addr=c1:9012;cluster=prod;authority=" + AUTH_UUID + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_SYNTAX
        );
    }

    @Test
    public void testAddrListBoundsAndMalformedEndpoints() {
        // 16 addrs allowed.
        StringBuilder addrs16 = new StringBuilder();
        for (int i = 1; i <= 16; i++) {
            if (i > 1) {
                addrs16.append(',');
            }
            addrs16.append("c").append(i).append(".prod:9012");
        }
        String ok16 = "wss::addr=" + addrs16 + ";cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;";
        Assert.assertEquals(16, DiscoveryConnectConfig.parse(ok16).addrs().size());

        // 17 addrs rejected.
        String bad17 = "wss::addr=" + addrs16 + ",c17.prod:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;";
        assertFails(bad17, ErrorKind.TOO_MANY_ADDRS);

        // Malformed addresses rejected.
        String[] badAddrs = {
                "c1:0",
                "c1:09012",
                "c1:65536",
                "c1",
                "wss://c1:9012",
                "c1:9012/v1/discovery",
                "c1:9012?foo=1",
                "user@c1:9012",
                "1.2.3.999:9012",
                "01.2.3.4:9012",
                "::1:9012",
                "[::1]",
                "[::1]:0",
                "[::1%eth0]:9012",
                "[127.0.0.1]:9012",
                "c1:9012,",
                ",c1:9012",
                "-bad.prod:9012",
                "bad-.prod:9012",
                ".bad.prod:9012"
        };
        for (int i = 0; i < badAddrs.length; i++) {
            String raw = "wss::addr=" + badAddrs[i] + ";cluster=prod;authority=" + AUTH_UUID
                    + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;";
            assertFails(raw, ErrorKind.INVALID_ADDR);
        }
    }

    @Test
    public void testStaleAfterMsAndUuidBounds() {
        String[] badMs = {"0", "01", "3600001", "-1", "abc", "00", "999999999999999999999"};
        for (int i = 0; i < badMs.length; i++) {
            String raw = "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                    + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;stale_after_ms=" + badMs[i] + ";";
            assertFails(raw, ErrorKind.INVALID_STALE_AFTER_MS);
        }

        // Min (1) and max (3600000) accepted.
        DiscoveryConnectConfig min = DiscoveryConnectConfig.parse(
                "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                        + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;stale_after_ms=1;"
        );
        Assert.assertEquals(Long.valueOf(1L), min.staleAfterMs());
        DiscoveryConnectConfig max = DiscoveryConnectConfig.parse(
                "wss::addr=c1:9012;cluster=prod;authority=" + AUTH_UUID
                        + ";tls_roots=/ca;tls_cert=/c;tls_key=/k;stale_after_ms=3600000;"
        );
        Assert.assertEquals(Long.valueOf(3_600_000L), max.staleAfterMs());

        // Uppercase or malformed authority UUID rejected.
        assertFails(
                "wss::addr=c1:9012;cluster=prod;authority=11111111-1111-4111-8111-11111111111A;"
                        + "tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_AUTHORITY
        );
        assertFails(
                "wss::addr=c1:9012;cluster=prod;authority=not-a-uuid;tls_roots=/ca;tls_cert=/c;tls_key=/k;",
                ErrorKind.INVALID_AUTHORITY
        );
    }

    @Test
    public void testStringWithTwoDiscoveryKeysGetsManagedError() {
        String[] requiredKeys = {"addr", "cluster", "authority", "tls_roots", "tls_cert", "tls_key"};
        String[] requiredPairs = {
                "addr=c1:9012;",
                "cluster=prod;",
                "authority=" + AUTH_UUID + ";",
                "tls_roots=/ca;",
                "tls_cert=/c;",
                "tls_key=/k;"
        };
        String complete = "";
        for (int i = 0; i < requiredPairs.length; i++) {
            complete += requiredPairs[i];
        }

        for (int i = 0; i < requiredPairs.length; i++) {
            String raw = "wss::" + complete.replace(requiredPairs[i], "");
            Assert.assertEquals(raw, requiredKeys[i],
                    assertSenderFails(raw, ErrorKind.MISSING_REQUIRED_KEY).getDetailKey());
        }

        String[] wrongSchemes = {"ws", "http", "https", "tcp", "tcps", "udp", "s3"};
        for (int i = 0; i < wrongSchemes.length; i++) {
            Assert.assertEquals(wrongSchemes[i],
                    assertSenderFails(wrongSchemes[i] + "::" + complete, ErrorKind.UNSUPPORTED_SCHEME).getDetailKey());
        }
        assertSenderFails("WSS::" + complete, ErrorKind.INVALID_SCHEME);

        // One of cluster and authority plus any second discovery-only key is enough.
        // Columns: the two keys, and the first required key that is missing.
        String[][] pairs = {
                {"cluster=prod;authority=" + AUTH_UUID + ";", "tls_roots"},
                {"cluster=prod;identity=a.test;", "authority"},
                {"cluster=prod;stale_after_ms=1;", "authority"},
                {"cluster=prod;tls_cert=/c;", "authority"},
                {"tls_key=/k;cluster=prod;", "authority"},
                {"authority=" + AUTH_UUID + ";identity=a.test;", "cluster"},
                {"authority=" + AUTH_UUID + ";stale_after_ms=1;", "cluster"},
                {"authority=" + AUTH_UUID + ";tls_cert=/c;", "cluster"},
                {"tls_key=/k;authority=" + AUTH_UUID + ";", "cluster"},
                // The value is "/ca;": an escaped semicolon, then the separator.
                {"tls_roots=/ca;;;cluster=prod;authority=" + AUTH_UUID + ";", "tls_cert"},
        };
        for (int i = 0; i < pairs.length; i++) {
            String raw = "wss::addr=c1:9012;" + pairs[i][0];
            Assert.assertEquals(raw, pairs[i][1],
                    assertSenderFails(raw, ErrorKind.MISSING_REQUIRED_KEY).getDetailKey());
        }
    }

    @Test
    public void testStringWithoutTwoDiscoveryKeysGetsOrdinaryParserError() {
        // Expected messages are what the ordinary parser says about a key it does not know.
        String[][] cases = {
                {"http::addr=localhost:9000;cluster=x;", "unknown configuration key [key=cluster]"},
                {"https::addr=localhost:9000;authority=x;", "unknown configuration key [key=authority]"},
                {"tcp::addr=localhost:9009;identity=x;", "unknown configuration key [key=identity]"},
                {"tcps::addr=localhost:9009;stale_after_ms=1;", "unknown configuration key [key=stale_after_ms]"},
                {"udp::addr=localhost:9007;tls_cert=/c;", "unknown configuration key [key=tls_cert]"},
                {"http::addr=localhost:9000;tls_cert=/c;tls_key=/k;", "unknown configuration key [key=tls_cert]"},
                {"ws::addr=localhost:9000;cluster=x;", "unknown configuration key: cluster"},
                {"wss::addr=localhost:9000;cluster=x;", "unknown configuration key: cluster"},
                {"wss::addr=localhost:9000;authority=x;", "unknown configuration key: authority"},
                {"wss::addr=localhost:9000;identity=x;", "unknown configuration key: identity"},
                {"wss::addr=localhost:9000;stale_after_ms=1;", "unknown configuration key: stale_after_ms"},
                {"wss::addr=localhost:9000;tls_cert=/c;", "unknown configuration key: tls_cert"},
                {"wss::addr=localhost:9000;tls_key=/k;", "unknown configuration key: tls_key"},
                {"wss::addr=localhost:9000;tls_roots=/ca;tls_cert=/c;tls_key=/k;", "unknown configuration key: tls_cert"},
                {"wss::addr=localhost:9000;identity=x;stale_after_ms=1;tls_cert=/c;tls_key=/k;",
                        "unknown configuration key: identity"},
                // A repeated key is still one key.
                {"wss::addr=localhost:9000;cluster=x;cluster=y;", "unknown configuration key: cluster"},
                // Key text inside a value is not a key, also after an escaped semicolon.
                {"wss::addr=localhost:9000;token=authority=x,tls_cert=y;cluster=z;", "unknown configuration key: cluster"},
                {"wss::addr=localhost:9000;username=u;password=p;;authority=x;;tls_cert=/c;;;cluster=z;",
                        "unknown configuration key: cluster"},
                {"wss::addr=localhost:9000; cluster=x;authority=y;",
                        "invalid configuration string: key must be consist of alpha-numerical ascii characters "
                                + "and underscore, not ' ' at position 25"},
                {"cluster=x;authority=y;",
                        "invalid configuration string: bad separator, expected ':' got '=' at position 7"},
        };
        for (int i = 0; i < cases.length; i++) {
            try {
                Sender.builder(cases[i][0]);
                Assert.fail("expected Sender.builder to fail for: " + cases[i][0]);
            } catch (LineSenderException e) {
                Assert.assertEquals(cases[i][0], cases[i][1], e.getMessage());
            }
        }
        Assert.assertFalse(DiscoveryConnectConfig.looksLikeDiscoveryConnectString(null));
    }

    @Test
    public void testRandomMalformedInputsNeverThrowUnexpectedExceptions() {
        Random rnd = new Random(0x5EED_C0FFEEL);
        String alphabet = "wss::addr=c1:9012;,[]0123456789abcdef-\t\n\r\0 /?@#";
        for (int iter = 0; iter < 500; iter++) {
            int len = rnd.nextInt(180);
            StringBuilder sb = new StringBuilder(len);
            for (int j = 0; j < len; j++) {
                sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
            }
            try {
                DiscoveryConnectConfig.parse(sb.toString());
            } catch (ManagedDiscoveryConfigException expected) {
                Assert.assertNotNull(expected.getErrorKind());
            }
        }
    }

    private static ManagedDiscoveryConfigException assertFails(String raw, ErrorKind expectedKind) {
        try {
            DiscoveryConnectConfig.parse(raw);
            Assert.fail("expected ManagedDiscoveryConfigException(" + expectedKind + ") for: " + raw);
            return null;
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(
                    "unexpected error kind for [" + raw + "]: " + e.getMessage(),
                    expectedKind,
                    e.getErrorKind()
            );
            return e;
        }
    }

    private static ManagedDiscoveryConfigException assertSenderFails(String raw, ErrorKind expectedKind) {
        try {
            Sender.builder(raw);
            Assert.fail("expected Sender.builder to fail with " + expectedKind + " for: " + raw);
            return null;
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(raw, expectedKind, e.getErrorKind());
            return e;
        }
    }

    private static String repeat(char c, int count) {
        StringBuilder sb = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            sb.append(c);
        }
        return sb.toString();
    }
}
