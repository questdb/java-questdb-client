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
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.util.Random;

import static io.questdb.client.test.cutlass.qwp.client.managed.LeafCertificateIdentityTest.assertFailsWithoutSecret;
import static io.questdb.client.test.cutlass.qwp.client.managed.LeafCertificateIdentityTest.hex;
import static io.questdb.client.test.cutlass.qwp.client.managed.LeafCertificateIdentityTest.keyForms;

/**
 * Exhaustive unit and torture tests for {@link DiscoveryConnectConfig} matching
 * {@code crates/managed-types/tests/locator_and_connect_torture.rs} and
 * {@code docs/managed-registration-contract.md} §2.1 &amp; §2.3.
 */
public class DiscoveryConnectConfigTest {

    private static final String AUTHORITY_REFUSED = "invalid authority UUID (expected lower-case hex digits in groups of 8-4-4-4-12)";
    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";
    private static final String BAD_NAME = "malformed attribute syntax: attribute key must match [a-z][a-z0-9_]*";
    private static final String[] OPTIONS = {"addr", "cluster", "authority", "tls_roots", "tls_cert", "tls_key"};
    private static final String[] PATH_OPTIONS = {"tls_roots", "tls_cert", "tls_key"};
    private static final String STALE_AFTER_REFUSED = "invalid stale_after_ms value (expected 1..=3600000, only digits, no zero in front)";
    private static final String[] VALUES = {"c1:9012", "prod", AUTH_UUID, "/ca", "/c", "/k"};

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
        // The hint names the options that take a path, because the others do not.
        for (String option : new String[]{"addr", "cluster", "tls_key", "extra_key"}) {
            assertRefusedEverywhere(option, connectString(option, pemPayloads[2]), null, ErrorKind.INLINE_SECRET_FORBIDDEN, option,
                    "inline secret or PEM material is forbidden in key '" + option + "'; tls_roots, tls_cert and tls_key take file paths");
        }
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
                "coord_1:9012",
                "user@c1:9012",
                "1.2.3.999:9012",
                "10.0.0.256:9012",
                "1.2.3:9012",
                "c1.2:9012",
                "12:9012",
                "c1.prod.:9012",
                "c1..prod:9012",
                "c1:90l2",
                "c1:+9012",
                repeat('a', 64) + ":9012",
                repeat("a.", 126) + "ab:9012",
                "[::ffff:10.0.0.1]:9012",
                "2001:db8::1:9012",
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
            String badAddr = badAddrs[i];
            // Only an address with the comma at its end has a good entry in front of the bad one.
            int entry = "c1:9012,".equals(badAddr) ? 2 : 1;
            assertAddressRefused(badAddr, null, entry);
            assertAddressRefused("c0:9012," + badAddr, null, entry + 1);
            if (badAddr.indexOf(',') < 0) {
                assertFailsWithoutSecret(badAddr, () -> DiscoveryConnectConfig.HostPort.parse(badAddr), null,
                        ErrorKind.INVALID_ADDR, "addr", addressRefused(1));
            }
        }
        // Each is as close to a rule of the text as an address may be.
        for (String good : new String[]{"c1:1", "c1:65535", "10.0.0.255:9012", "0.0.0.0:9012", "1a:9012", "c1.2b:9012", "c--1.2-3:9012",
                repeat('a', 63) + ":9012", repeat("a.", 126) + "a:9012", "[::1]:9012"}) {
            Assert.assertEquals(good, DiscoveryConnectConfig.HostPort.parse(good).toString());
        }
        Assert.assertEquals("c1.prod:9012", DiscoveryConnectConfig.HostPort.parse("C1.prod:9012").toString());
        Assert.assertEquals("[2001:db8::1]:9012", DiscoveryConnectConfig.HostPort.parse("[2001:DB8::1]:9012").toString());
        for (String nothing : new String[]{null, ""}) {
            assertFailsWithoutSecret("no address", () -> DiscoveryConnectConfig.HostPort.parse(nothing), null,
                    ErrorKind.INVALID_ADDR, "addr", addressRefused(1));
        }
        // An empty entry is reported before the limit is, any other bad entry after it.
        assertAddressRefused(addrs16 + ",", null, 17);
        assertFails(connectString("addr", addrs16 + ",c1"), ErrorKind.TOO_MANY_ADDRS);
    }

    @Test
    public void testStaleAfterMsAndUuidBounds() {
        String[] badMs = {"0", "01", "030000", "+5", "3600001", "-1", "abc", "00", "99999999999999999999", "999999999999999999999"};
        for (int i = 0; i < badMs.length; i++) {
            assertRefusedEverywhere(badMs[i], connectString("stale_after_ms", badMs[i]), null,
                    ErrorKind.INVALID_STALE_AFTER_MS, "stale_after_ms", STALE_AFTER_REFUSED);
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
        assertRefusedEverywhere("upper case", connectString("authority", "11111111-1111-4111-8111-11111111111A"), null,
                ErrorKind.INVALID_AUTHORITY, null, AUTHORITY_REFUSED);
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
    public void testBrokenStringWithADiscoveryKeyDoesNotShowTheValueBeforeIt() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("ca");
        String ec = keyForms(ca)[0][1];
        String rsa = keyForms(ManagedTestPki.issueLeaf(ca, "rsa", null, null, null, true))[3][1];
        String rest = ";cluster=prod;authority=" + AUTH_UUID + ";tls_cert=/c;";
        // Columns: what is broken, the secret, the string; % is a control character.
        String[][] managed = {
                {"tls_key", ec, "wss::addr=h:1;tls_key=" + ec + '%' + rest},
                {"RSA key", rsa, "wss::addr=h:1;tls_key=" + rsa + '%' + rest},
                {"tls_key, then a space", ec, "wss::addr=h:1;tls_key=" + ec + "% " + rest},
                {"tls_roots", ec, "wss::addr=h:1;tls_roots=" + ec + '%' + rest},
                {"addr", ec, "wss::addr=" + ec + '%' + rest},
                {"http", ec, "http::tls_key=" + ec + '%' + rest},
                {"tcp", ec, "tcp::addr=" + ec + '%' + rest},
                {"character near the start", null, "ws::addr=h%" + rest},
                {"no cluster and no authority", ec, "wss::addr=h:1;tls_key=" + ec + "%;"},
                {"no semicolon at the end", ec, "wss::addr=h:1;tls_key=" + ec + '%'},
                {"names on lines of their own", ec, "wss::tls_roots=" + ec + "%;%cluster=x;%authority=y"},
                {"one name on a line of its own", ec, "wss::tls_roots=" + ec + "%;%  cluster=x"},
                {"spaces after a name", ec, "wss::tls_roots=" + ec + "%;cluster %=x"},
                {"name with the character inside", ec, "wss::tls_roots=" + ec + "%;clu%ster=x"},
                {"broken name with a value before the key", ec, "wss::tls_roots=" + ec + "%;a b=1;cluster=x"},
                {"name without a value before the key", ec, "wss::tls_roots=" + ec + "%;junk;cluster=x"},
                {"empty name before the key", ec, "wss::tls_roots=" + ec + "%;=1;cluster=x"},
                {"escaped semicolon before the key", ec, "wss::tls_roots=" + ec + "%;token=a;;b;cluster=x"},
                {"escaped semicolon at the end of a value", ec, "wss::tls_roots=" + ec + "%;token=a;;;cluster=x"},
                {"key without a value", ec, "wss::tls_roots=" + ec + "%;cluster"},
                {"each discovery key alone", ec, "wss::token=" + ec + "%;authority=x"},
                {"each discovery key alone", ec, "wss::token=" + ec + "%;identity=x"},
                {"each discovery key alone", ec, "wss::token=" + ec + "%;stale_after_ms=x"},
                {"each discovery key alone", ec, "wss::token=" + ec + "%;tls_cert=x"},
                {"each discovery key alone", ec, "wss::token=" + ec + "%;tls_key=x"},
                {"the key before the broken value", ec, "wss::identity=x;token=" + ec + '%'},
        };
        // The first and the last character of both ranges that the ordinary parser refuses, and common ones.
        for (char control : new char[]{'\0', '\n', '\r', '\t', '\u001f', '\u007f', '\u0085', '\u009f'}) {
            for (String[] row : managed) {
                String raw = row[2].replace('%', control);
                assertRefusedEverywhere(row[0] + " U+" + Integer.toHexString(control), raw, row[1], ErrorKind.CONTROL_CHARACTER, null,
                        "control character is forbidden in connect string, at position " + raw.indexOf(control));
            }
        }

        // These break at a name, and the ordinary parser shows no value then.
        String brokenName = "wss::tls_key=" + ec + "; cluster=x;authority=y";
        assertOrdinaryParserFails(brokenName, ec, "invalid configuration string: key must be consist of alpha-numerical ascii characters "
                + "and underscore, not ' ' at position " + brokenName.indexOf(' '));
        String noValue = "wss::tls_key=" + ec + ";cluster;authority=y";
        assertOrdinaryParserFails(noValue, ec, "invalid configuration string: incomplete key-value pair before end of input at position "
                + (noValue.indexOf(";cluster;") + 8));
        String brokenScheme = "ws\ns::tls_key=" + ec + ";cluster=x;authority=y";
        assertOrdinaryParserFails(brokenScheme, ec, "invalid configuration string: bad separator, expected ':' got '\n' at position 2");
    }

    @Test
    public void testControlCharacterWithoutADiscoveryKeyGetsOrdinaryParserError() {
        String[][] cases = {
                {"wss::addr=h:1;token=abc\n;", "invalid configuration string: abcinvalid character '\\u000a' at position 23"},
                {"wss::addr=h:1;token=abc\u0085;", "invalid configuration string: abcinvalid character '\\u0085' at position 23"},
                {"http::addr=h:1;token=abc\n;", "invalid token [error=abcinvalid character '\\u000a' at position 24]"},
                {"wss::addr=h:1;token=abc\n", "invalid configuration string: abcinvalid character '\\u000a' at position 23"},
                {"wss::addr=h:1;token=abc\n;junk", "invalid configuration string: abcinvalid character '\\u000a' at position 23"},
                {"wss::addr=h:1;tls=1;token=a\n;", "invalid configuration string: ainvalid character '\\u000a' at position 27"},
                {"wss::addr=h:1;=1;token=a\n;", "invalid configuration string: empty key"},
                // Key text inside a value is not a key, also after an escaped semicolon.
                {"wss::addr=h:1;token=cluster=x\n;", "invalid configuration string: cluster=xinvalid character '\\u000a' at position 29"},
                {"wss::addr=h:1;token=a;;cluster=x\n;", "invalid configuration string: a;cluster=xinvalid character '\\u000a' at position 32"},
                {"wss::addr=h:1;a b=1;;cluster=x;token=a\n;", "invalid configuration string: key must be consist of alpha-numerical ascii "
                        + "characters and underscore, not ' ' at position 15"},
                {"wss::addr=h:1;xcluster=1;token=a\n;", "invalid configuration string: ainvalid character '\\u000a' at position 32"},
                {"wss::addr=h:1;clus ter=1;token=a\n;", "invalid configuration string: key must be consist of alpha-numerical ascii "
                        + "characters and underscore, not ' ' at position 18"},
        };
        for (String[] row : cases) {
            assertOrdinaryParserFails(row[0], null, row[1]);
        }
    }

    @Test
    public void testSecretInPlaceOfANameOrValueIsNotShown() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("ca");
        CertAndKey rsa = ManagedTestPki.issueLeaf(ca, "rsa", null, null, null, true);
        String rsaKey = keyForms(rsa)[0][1];
        String onePemLine = ca.keyPem().replace("\n", "");
        String pemBody = keyForms(ca)[0][1].substring(0, 64);
        for (String option : PATH_OPTIONS) {
            assertRefusedEverywhere("RSA key in " + option, connectString(option, rsaKey), rsaKey, ErrorKind.INVALID_PATH, option,
                    "invalid path for key '" + option + "': path length must be 1..=1024 bytes");
            assertRefusedEverywhere("PEM on one line in " + option, connectString(option, onePemLine), pemBody,
                    ErrorKind.INLINE_SECRET_FORBIDDEN, option,
                    "inline secret or PEM material is forbidden in key '" + option + "'; tls_roots, tls_cert and tls_key take file paths");
            String pem = connectString(option, ca.keyPem());
            assertRefusedEverywhere("PEM in " + option, pem, pemBody, ErrorKind.CONTROL_CHARACTER, null,
                    "control character is forbidden in connect string, at position " + pem.indexOf('\n'));
            // The neighbours of the refused characters are part of a path.
            for (String path : new String[]{"/a b", "/a~b", "/a\u00a0b"}) {
                Assert.assertNotNull(DiscoveryConnectConfig.parse(connectString(option, path)));
            }
        }
        String twoFiles = connectString("tls_key", hex(rsa.keyPem().getBytes(StandardCharsets.US_ASCII)) + rsaKey);
        assertRefusedEverywhere("over 4,096 bytes", twoFiles, rsaKey, ErrorKind.TOO_LONG, null, "connect string exceeds 4096 bytes");

        for (String[] form : keyForms(ca)) {
            String key = form[1];
            assertRefusedEverywhere("addr, " + form[0], connectString("addr", key), key, ErrorKind.INVALID_ADDR, "addr", addressRefused(1));
            assertAddressRefused(key + ":9012", key, 1);
            assertAddressRefused("c1:9012," + key, key, 2);
            assertAddressRefused(key + ",c1:9012", key, 1);
            assertFailsWithoutSecret(form[0], () -> DiscoveryConnectConfig.HostPort.parse(key), key,
                    ErrorKind.INVALID_ADDR, "addr", addressRefused(1));
            assertRefusedEverywhere("authority, " + form[0], connectString("authority", key), key,
                    ErrorKind.INVALID_AUTHORITY, null, AUTHORITY_REFUSED);
            assertRefusedEverywhere("stale_after_ms, " + form[0], connectString("stale_after_ms", key), key,
                    ErrorKind.INVALID_STALE_AFTER_MS, "stale_after_ms", STALE_AFTER_REFUSED);
        }
        String colons = hexKey(true).replaceAll("..(?=.)", "$0:");
        assertAddressRefused(colons, colons, 1);

        // Base64 is no valid name, and neither is hex that starts with a digit.
        String base64 = keyForms(ca)[0][1];
        String digits = hexKey(false);
        String letters = hexKey(true);
        assertRefusedEverywhere("base64 as name", connectString(base64, "1"), base64, ErrorKind.INVALID_SYNTAX, null, BAD_NAME);
        assertRefusedEverywhere("hex as name", connectString(digits, "1"), digits, ErrorKind.INVALID_SYNTAX, null, BAD_NAME);
        assertRefusedEverywhere("no =", connectString(null, null) + letters, letters, ErrorKind.INVALID_SYNTAX, null,
                "malformed attribute syntax: missing '=' in attribute segment");
        assertRefusedEverywhere("no = before ;", connectString(null, null) + letters + ';', letters, ErrorKind.INVALID_SYNTAX, null,
                "malformed attribute syntax: unexpected ';' before '=' in attribute key");
        for (String value : new String[]{"1", "", " 1", "1 ", onePemLine}) {
            assertNameHidden(connectString(letters, value), letters);
        }
        assertNameHidden(connectString(letters, "1") + letters + "=2;", letters);

        // The longest option name has 45 characters.
        String longest = letters.substring(0, 45);
        assertRefusedEverywhere("45 characters", connectString(longest, "1"), null, ErrorKind.UNKNOWN_KEY, longest, "unknown key '" + longest + "'");
        assertNameHidden(connectString(letters.substring(0, 46), "1"), letters.substring(0, 46));
        assertRefusedEverywhere("unknown name", connectString("extra_key", "1"), null, ErrorKind.UNKNOWN_KEY, "extra_key", "unknown key 'extra_key'");
        assertRefusedEverywhere("duplicate name", connectString(null, null) + "cluster=x;", null, ErrorKind.DUPLICATE_KEY, "cluster",
                "duplicate key 'cluster'");

        String tail = connectString(null, null).substring("wss".length());
        assertRefusedEverywhere("scheme", letters + tail, letters, ErrorKind.UNSUPPORTED_SCHEME, null, "unsupported scheme (expected 'wss')");
        assertRefusedEverywhere("scheme of 46 characters", letters.substring(0, 46) + tail, letters.substring(0, 46),
                ErrorKind.UNSUPPORTED_SCHEME, null, "unsupported scheme (expected 'wss')");
        assertRefusedEverywhere("scheme of 45 characters", longest + tail, null, ErrorKind.UNSUPPORTED_SCHEME, longest,
                "unsupported scheme '" + longest + "' (expected 'wss')");
        assertRefusedEverywhere("scheme that starts with a digit", digits + tail, digits, ErrorKind.INVALID_SCHEME, null, "invalid scheme syntax");
    }

    @Test
    public void testToStringShowsNoValueThatCanBeAKey() throws Exception {
        String key = keyForms(ManagedTestPki.createCa("ca"))[0][1];
        String full = "DiscoveryConnectConfig{addrs=[c1:9012], authority='" + AUTH_UUID + "', staleAfterMs=";
        for (String option : new String[]{"cluster", "tls_roots", "tls_cert", "tls_key", "identity"}) {
            Assert.assertEquals(option, full + "null}", DiscoveryConnectConfig.parse(connectString(option, key)).toString());
        }
        Assert.assertEquals(full + "7}", DiscoveryConnectConfig.parse(connectString("stale_after_ms", "7")).toString());
        Assert.assertEquals(key, DiscoveryConnectConfig.parse(connectString("cluster", key)).cluster());

        String namespace = "sha256:" + String.format("%064d", 1);
        Assert.assertEquals(
                "ManagedScope{authorityId='" + AUTH_UUID + "', storageNamespace='" + namespace + "'}",
                new ManagedScope(AUTH_UUID, key, namespace).toString()
        );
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

    private static String addressRefused(int entry) {
        return "invalid coordinator address: entry " + entry + " of addr is not host:port or [ipv6]:port;"
                + " a host is an IPv4 address or a name of up to 253 characters, a name has no dot at either end,"
                + " each part between dots has 1 to 63 letters, digits or '-' and no '-' at either end, and the last part is not a number;"
                + " an IPv6 address has no zone and is not IPv4-mapped; a port is a number from 1 to 65535, only digits;"
                + " numbers have no extra zero in front";
    }

    private static void assertAddressRefused(String addr, String secret, int entry) {
        assertRefusedEverywhere(addr, connectString("addr", addr), secret, ErrorKind.INVALID_ADDR, "addr", addressRefused(entry));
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

    private static void assertNameHidden(String raw, String name) {
        assertRefusedEverywhere(raw, raw, name, ErrorKind.UNKNOWN_KEY, null, "unknown key at position " + raw.indexOf(name)
                + ": its name of " + name.length() + " characters is not shown, it may be a secret");
    }

    /**
     * Expects the exact error of the ordinary parser, which is not a managed one.
     */
    private static void assertOrdinaryParserFails(String raw, String secret, String message) {
        Assert.assertFalse(raw, DiscoveryConnectConfig.looksLikeDiscoveryConnectString(raw));
        Assert.assertEquals(raw, LineSenderException.class,
                assertFailsWithoutSecret(raw, () -> Sender.builder(raw), secret, message).getClass());
    }

    /**
     * Expects the same error from the parser and from the sender, which decides first whether the string is managed.
     */
    private static void assertRefusedEverywhere(
            String name,
            String raw,
            String secret,
            ErrorKind kind,
            String detailKey,
            String message
    ) {
        assertFailsWithoutSecret("parse, " + name, () -> DiscoveryConnectConfig.parse(raw), secret, kind, detailKey, message);
        assertFailsWithoutSecret("sender, " + name, () -> Sender.builder(raw), secret, kind, detailKey, message);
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

    /**
     * A complete connect string with one option changed or added.
     */
    private static String connectString(String option, String value) {
        StringBuilder sb = new StringBuilder("wss::");
        boolean isAdded = option != null;
        for (int i = 0; i < OPTIONS.length; i++) {
            boolean isChanged = OPTIONS[i].equals(option);
            isAdded &= !isChanged;
            sb.append(OPTIONS[i]).append('=').append(isChanged ? value : VALUES[i]).append(';');
        }
        return isAdded ? sb.append(option).append('=').append(value).append(';').toString() : sb.toString();
    }

    /**
     * The 32 bytes of a new EC key in hex, starting with a letter or with a digit.
     */
    private static String hexKey(boolean startsWithLetter) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(256);
        while (true) {
            BigInteger scalar = ((ECPrivateKey) generator.generateKeyPair().getPrivate()).getS();
            String key = String.format("%064x", scalar);
            if (Character.isLetter(key.charAt(0)) == startsWithLetter) {
                return key;
            }
        }
    }

    private static String repeat(char c, int count) {
        return repeat(String.valueOf(c), count);
    }

    private static String repeat(String text, int count) {
        StringBuilder sb = new StringBuilder(text.length() * count);
        for (int i = 0; i < count; i++) {
            sb.append(text);
        }
        return sb.toString();
    }
}
