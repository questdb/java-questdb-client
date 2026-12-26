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

import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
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
 * {@code managed_types::QwpDiscoveryConnectConfig} and
 * {@code docs/qwp-topology-discovery-design.md} §7.1.
 */
public class DiscoveryConnectConfigTest {

    private static final String AUTHORITY_REFUSED = "invalid authority UUID (expected lower-case hex digits in groups of 8-4-4-4-12)";
    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";
    private static final String BAD_NAME = "malformed attribute syntax: attribute key must match [a-z][a-z0-9_]*";
    private static final String[] OPTIONS = {"discovery", "discovery_cluster", "discovery_authority", "discovery_tls_roots", "discovery_tls_cert", "discovery_tls_key"};
    private static final String[] PATH_OPTIONS = {"discovery_tls_roots", "discovery_tls_cert", "discovery_tls_key", "tls_roots"};
    private static final String STALE_AFTER_REFUSED = "invalid discovery_stale_after_ms value (expected 1..=3600000, only digits, no zero in front)";
    private static final String[] VALUES = {"c1:9093", "prod", AUTH_UUID, "/ca", "/c", "/k"};

    @Test
    public void testSingleLoadBalancerGrammarOneWayTlsAndOptionalMtls() {
        // Canonical Wave-M single-LB one-way TLS 1.3 (JVM trust roots, no client cert/key).
        String oneWay = "wss::discovery=coord.prod.internal:9093;";
        DiscoveryConnectConfig oneWayCfg = DiscoveryConnectConfig.parse(oneWay);
        Assert.assertEquals(1, oneWayCfg.discoveryAddrs().size());
        Assert.assertEquals("coord.prod.internal", oneWayCfg.discoveryAddrs().get(0).host());
        Assert.assertEquals(9093, oneWayCfg.discoveryAddrs().get(0).port());
        Assert.assertEquals("coord.prod.internal:9093", oneWayCfg.discoveryAddrs().get(0).toString());
        Assert.assertFalse(oneWayCfg.usesMtls());
        Assert.assertNull(oneWayCfg.discoveryCluster());
        Assert.assertNull(oneWayCfg.discoveryAuthority());
        Assert.assertNull(oneWayCfg.effectiveDiscoveryTlsRoots());
        Assert.assertNull(oneWayCfg.effectiveQwpTlsRoots());
        Assert.assertEquals("any", oneWayCfg.target());
        Assert.assertNull(oneWayCfg.zone());
        Assert.assertEquals("prefer", oneWayCfg.zonePolicy());
        Assert.assertEquals(DiscoveryConnectConfig.DEFAULT_STALE_AFTER_MS, oneWayCfg.effectiveStaleAfterMs());

        // Single-LB one-way TLS with explicit CA roots, cluster/authority pins, target, zone, zone_policy=strict.
        for (String target : new String[]{"any", "primary", "replica"}) {
            for (String policy : new String[]{"prefer", "strict"}) {
                String singleLb = "wss::discovery=coord.prod.internal:9093;"
                        + "discovery_cluster=prod;discovery_authority=" + AUTH_UUID + ";"
                        + "discovery_tls_roots=/etc/qdb/coord-ca.pem;tls_roots=/etc/qdb/qdb-ca.pem;"
                        + "discovery_stale_after_ms=15000;target=" + target + ";zone=us-east-1a;zone_policy=" + policy + ";";
                DiscoveryConnectConfig cfg = DiscoveryConnectConfig.parse(singleLb);
                Assert.assertEquals(1, cfg.discoveryAddrs().size());
                Assert.assertFalse(cfg.usesMtls());
                Assert.assertEquals("prod", cfg.discoveryCluster());
                Assert.assertEquals(AUTH_UUID, cfg.discoveryAuthority());
                Assert.assertEquals("/etc/qdb/coord-ca.pem", cfg.effectiveDiscoveryTlsRoots());
                Assert.assertEquals("/etc/qdb/qdb-ca.pem", cfg.effectiveQwpTlsRoots());
                Assert.assertEquals(15_000L, cfg.effectiveStaleAfterMs());
                Assert.assertEquals(target, cfg.target());
                Assert.assertEquals("us-east-1a", cfg.zone());
                Assert.assertEquals(policy, cfg.zonePolicy());
            }
        }

        // Single-LB optional mTLS mode with explicit discovery_tls_cert + discovery_tls_key (+ optional discovery_identity).
        String mtls = "wss::discovery=coord.prod.internal:9093;"
                + "discovery_tls_roots=/etc/qdb/coord-ca.pem;"
                + "discovery_tls_cert=/etc/qdb/client.pem;"
                + "discovery_tls_key=/etc/qdb/client.key;"
                + "discovery_identity=spiffe://prod/writer-1;"
                + "target=primary;zone=us-east-1a;zone_policy=prefer;";
        DiscoveryConnectConfig mtlsCfg = DiscoveryConnectConfig.parse(mtls);
        Assert.assertEquals(1, mtlsCfg.discoveryAddrs().size());
        Assert.assertTrue(mtlsCfg.usesMtls());
        Assert.assertEquals("/etc/qdb/client.pem", mtlsCfg.discoveryTlsCert());
        Assert.assertEquals("/etc/qdb/client.key", mtlsCfg.discoveryTlsKey());
        Assert.assertEquals("spiffe://prod/writer-1", mtlsCfg.discoveryIdentity());
        Assert.assertEquals("primary", mtlsCfg.target());

        // Single-LB fail-closed rejections across DiscoveryConnectConfig, Sender, QwpQueryClient, and QuestDB.builder.
        Object[][] rejected = {
                {"ws::discovery=coord.prod.internal:9093;", ErrorKind.UNSUPPORTED_SCHEME},
                {"wss::discovery=coord.prod.internal:9093;tls_verify=unsafe_off;", ErrorKind.INSECURE_TLS_FORBIDDEN},
                {"wss::discovery=coord.prod.internal:9093;addr=qdb.prod.internal:9000;", ErrorKind.CONFLICTING_KEYS},
                {"wss::discovery=coord.prod.internal:9093;discovery_tls_cert=/etc/qdb/client.pem;", ErrorKind.UNPAIRED_MTLS_KEY},
                {"wss::discovery=coord.prod.internal:9093;discovery_tls_key=/etc/qdb/client.key;", ErrorKind.UNPAIRED_MTLS_KEY},
                {"wss::discovery=coord.prod.internal:9093;discovery_identity=spiffe://prod/writer-1;", ErrorKind.IDENTITY_WITHOUT_MTLS_CERT},
                {"wss::discovery=coord.prod.internal:9093;zone_policy=strict;", ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE},
                {"wss::discovery=coord.prod.internal:9093,COORD.PROD.INTERNAL:9093;", ErrorKind.DUPLICATE_ADDR},
        };
        for (int i = 0; i < rejected.length; i++) {
            String raw = (String) rejected[i][0];
            ErrorKind kind = (ErrorKind) rejected[i][1];
            assertFails(raw, kind);
            assertSenderFails(raw, kind);
            assertQueryFails(raw, kind);
            assertQuestDbFails(raw, kind);
        }

        // Unknown key on single-LB connect string rejected fail-closed by all entrypoints.
        String unknownKey = "wss::discovery=coord.prod.internal:9093;unknown_param=1;";
        assertFails(unknownKey, ErrorKind.UNKNOWN_KEY);
        try {
            Sender.builder(unknownKey);
            Assert.fail("expected Sender.builder to reject unknown_param");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("unknown_param"));
        }
        try {
            QwpQueryClient.fromConfig(unknownKey);
            Assert.fail("expected QwpQueryClient.fromConfig to reject unknown_param");
        } catch (RuntimeException expected) {
            Assert.assertTrue(expected.getMessage().contains("unknown_param"));
        }
        try {
            QuestDB.builder().fromConfig(unknownKey).build().close();
            Assert.fail("expected QuestDB.builder to reject unknown_param");
        } catch (Exception expected) {
            Assert.assertTrue(expected.getMessage().contains("unknown_param"));
        }
    }

    @Test
    public void testValidMinimalOneWayTlsAndFullMtlsConnectStrings() {
        // Minimal: one-way TLS with OS trust roots, no cluster/authority/mTLS required.
        String minimal = "wss::discovery=coord-1.prod:9093,coord-2.prod:9093,coord-3.prod:9093;";
        DiscoveryConnectConfig cfg = DiscoveryConnectConfig.parse(minimal);
        Assert.assertEquals(3, cfg.discoveryAddrs().size());
        Assert.assertEquals("coord-1.prod:9093", cfg.discoveryAddrs().get(0).toString());
        Assert.assertEquals("coord-2.prod:9093", cfg.discoveryAddrs().get(1).toString());
        Assert.assertEquals("coord-3.prod:9093", cfg.discoveryAddrs().get(2).toString());
        Assert.assertNull(cfg.discoveryCluster());
        Assert.assertNull(cfg.discoveryAuthority());
        Assert.assertNull(cfg.discoveryTlsRoots());
        Assert.assertNull(cfg.discoveryTlsCert());
        Assert.assertNull(cfg.discoveryTlsKey());
        Assert.assertNull(cfg.discoveryIdentity());
        Assert.assertNull(cfg.discoveryStaleAfterMs());
        Assert.assertEquals(DiscoveryConnectConfig.DEFAULT_STALE_AFTER_MS, cfg.effectiveStaleAfterMs());
        Assert.assertNull(cfg.tlsRoots());
        Assert.assertNull(cfg.effectiveDiscoveryTlsRoots());
        Assert.assertNull(cfg.effectiveQwpTlsRoots());
        Assert.assertFalse(cfg.usesMtls());
        Assert.assertEquals("any", cfg.target());
        Assert.assertNull(cfg.zone());
        Assert.assertEquals("prefer", cfg.zonePolicy());

        // Full config without optional trailing semicolon, uppercase host, IPv6, IPv4, ;; escaping, mTLS, zone_policy=strict.
        String full = "wss::discovery=[::1]:9093,127.0.0.1:9094,COORD-3.PROD:9095;"
                + "discovery_cluster=prod-eu;discovery_authority=" + AUTH_UUID + ";"
                + "discovery_tls_roots=/etc/qdb/ca;;1.pem;discovery_tls_cert=/etc/qdb/client.pem;discovery_tls_key=/etc/qdb/client.key;"
                + "discovery_identity=spiffe://prod/qwp-client-1;discovery_stale_after_ms=45000;"
                + "tls_roots=/etc/qdb/qdb-ca.pem;tls_verify=on;target=replica;zone=eu-west-1a;zone_policy=strict";
        DiscoveryConnectConfig fullCfg = DiscoveryConnectConfig.parse(full);
        Assert.assertEquals(3, fullCfg.addrs().size());
        Assert.assertEquals("[::1]:9093", fullCfg.addrs().get(0).toString());
        Assert.assertEquals("::1", fullCfg.addrs().get(0).host());
        Assert.assertEquals(9093, fullCfg.addrs().get(0).port());
        Assert.assertEquals("127.0.0.1:9094", fullCfg.addrs().get(1).toString());
        Assert.assertEquals("coord-3.prod:9095", fullCfg.addrs().get(2).toString());
        Assert.assertEquals("/etc/qdb/ca;1.pem", fullCfg.discoveryTlsRoots());
        Assert.assertEquals("/etc/qdb/qdb-ca.pem", fullCfg.tlsRoots());
        Assert.assertEquals("/etc/qdb/ca;1.pem", fullCfg.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/qdb/qdb-ca.pem", fullCfg.effectiveQwpTlsRoots());
        Assert.assertTrue(fullCfg.usesMtls());
        Assert.assertEquals("spiffe://prod/qwp-client-1", fullCfg.discoveryIdentity());
        Assert.assertEquals(Long.valueOf(45_000L), fullCfg.discoveryStaleAfterMs());
        Assert.assertEquals(45_000L, fullCfg.effectiveStaleAfterMs());
        Assert.assertEquals("replica", fullCfg.target());
        Assert.assertEquals("eu-west-1a", fullCfg.zone());
        Assert.assertEquals("strict", fullCfg.zonePolicy());
    }

    @Test
    public void testTlsRootsInheritanceBothDirections() {
        DiscoveryConnectConfig qwpOnly = DiscoveryConnectConfig.parse("wss::discovery=c1:9093;tls_roots=/etc/shared-ca.pem;");
        Assert.assertEquals("/etc/shared-ca.pem", qwpOnly.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/shared-ca.pem", qwpOnly.effectiveQwpTlsRoots());

        DiscoveryConnectConfig discOnly = DiscoveryConnectConfig.parse("wss::discovery=c1:9093;discovery_tls_roots=/etc/disc-ca.pem;");
        Assert.assertEquals("/etc/disc-ca.pem", discOnly.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/disc-ca.pem", discOnly.effectiveQwpTlsRoots());

        DiscoveryConnectConfig split = DiscoveryConnectConfig.parse(
                "wss::discovery=c1:9093;discovery_tls_roots=/etc/disc-ca.pem;tls_roots=/etc/qwp-ca.pem;"
        );
        Assert.assertEquals("/etc/disc-ca.pem", split.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/qwp-ca.pem", split.effectiveQwpTlsRoots());
    }

    @Test
    public void testTripleSemicolonAndEscapingRules() {
        String triple = "wss::discovery=c1:9093;discovery_tls_roots=/ca;;;discovery_tls_cert=/c;discovery_tls_key=/k;";
        DiscoveryConnectConfig cfg = DiscoveryConnectConfig.parse(triple);
        Assert.assertEquals("/ca;", cfg.discoveryTlsRoots());
        Assert.assertEquals("/c", cfg.discoveryTlsCert());
        Assert.assertEquals("/k", cfg.discoveryTlsKey());

        // Double semicolon at end of string without trailing separator decodes to literal ';'.
        String endEscaped = "wss::discovery=c1:9093;discovery_tls_roots=/ca;discovery_tls_cert=/c;discovery_tls_key=/k;;";
        DiscoveryConnectConfig cfg2 = DiscoveryConnectConfig.parse(endEscaped);
        Assert.assertEquals("/k;", cfg2.discoveryTlsKey());

        // Leading semicolon before first key rejected.
        assertFails("wss::;discovery=c1:9093;", ErrorKind.INVALID_SYNTAX);
        assertFails("wss::discovery=c1:9093; ;discovery_cluster=prod;", ErrorKind.INVALID_SYNTAX);
    }

    @Test
    public void testSchemeRejection() {
        String tail = "discovery=c1:9093;discovery_cluster=prod;";
        for (String badScheme : new String[]{"ws", "https", "http", "tcp", "s3"}) {
            ManagedDiscoveryConfigException ex = assertFails(badScheme + "::" + tail, ErrorKind.UNSUPPORTED_SCHEME);
            Assert.assertEquals(badScheme, ex.getDetailKey());
        }

        // Sender.builder and QwpQueryClient.fromConfig must reject ws::discovery=... fail-closed.
        assertSenderFails("ws::" + tail, ErrorKind.UNSUPPORTED_SCHEME);
        assertQueryFails("ws::" + tail, ErrorKind.UNSUPPORTED_SCHEME);

        assertFails(tail, ErrorKind.MISSING_SCHEME);
        assertFails("WSS::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("1wss::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("::" + tail, ErrorKind.INVALID_SCHEME);
        assertFails("wss::", ErrorKind.INVALID_SYNTAX);
        assertFails("", ErrorKind.EMPTY);
        assertFails(null, ErrorKind.EMPTY);
    }

    @Test
    public void testMutualExclusionMtlsPairingTlsVerifyAndZonePolicy() {
        // addr= and discovery= cannot be combined.
        assertFails("wss::discovery=c1:9093;addr=qdb:9000;", ErrorKind.CONFLICTING_KEYS);
        assertSenderFails("wss::discovery=c1:9093;addr=qdb:9000;", ErrorKind.CONFLICTING_KEYS);
        assertQueryFails("wss::discovery=c1:9093;addr=qdb:9000;", ErrorKind.CONFLICTING_KEYS);

        // Orphaned discovery_* keys without discovery= rejected on both Sender and QwpQueryClient.
        for (String orphan : new String[]{
                "wss::addr=qdb:9000;discovery_cluster=prod;",
                "wss::addr=qdb:9000;discovery_authority=" + AUTH_UUID + ";",
                "wss::addr=qdb:9000;discovery_tls_roots=/ca;",
                "wss::addr=qdb:9000;discovery_tls_cert=/c;",
                "wss::addr=qdb:9000;discovery_tls_key=/k;",
                "wss::addr=qdb:9000;discovery_identity=spiffe://a;",
                "wss::addr=qdb:9000;discovery_stale_after_ms=5000;"
        }) {
            assertSenderFails(orphan, ErrorKind.CONFLICTING_KEYS);
            assertQueryFails(orphan, ErrorKind.CONFLICTING_KEYS);
        }

        // tls_verify=unsafe_off forbidden with discovery=.
        assertFails("wss::discovery=c1:9093;tls_verify=unsafe_off;", ErrorKind.INSECURE_TLS_FORBIDDEN);
        assertSenderFails("wss::discovery=c1:9093;tls_verify=unsafe_off;", ErrorKind.INSECURE_TLS_FORBIDDEN);
        assertQueryFails("wss::discovery=c1:9093;tls_verify=unsafe_off;", ErrorKind.INSECURE_TLS_FORBIDDEN);
        assertFails("wss::discovery=c1:9093;tls_verify=maybe;", ErrorKind.INVALID_TLS_VERIFY);

        // Unpaired mTLS credentials rejected.
        assertFails("wss::discovery=c1:9093;discovery_tls_cert=/c;", ErrorKind.UNPAIRED_MTLS_KEY);
        assertFails("wss::discovery=c1:9093;discovery_tls_key=/k;", ErrorKind.UNPAIRED_MTLS_KEY);
        assertSenderFails("wss::discovery=c1:9093;discovery_tls_cert=/c;", ErrorKind.UNPAIRED_MTLS_KEY);
        assertQueryFails("wss::discovery=c1:9093;discovery_tls_key=/k;", ErrorKind.UNPAIRED_MTLS_KEY);

        // discovery_identity requires mTLS cert/key.
        assertFails("wss::discovery=c1:9093;discovery_identity=spiffe://a;", ErrorKind.IDENTITY_WITHOUT_MTLS_CERT);
        assertSenderFails("wss::discovery=c1:9093;discovery_identity=spiffe://a;", ErrorKind.IDENTITY_WITHOUT_MTLS_CERT);

        // zone_policy=strict requires zone=.
        assertFails("wss::discovery=c1:9093;zone_policy=strict;", ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE);
        assertQueryFails("wss::discovery=c1:9093;zone_policy=strict;", ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE);
        assertFails("wss::discovery=c1:9093;zone=eu-west-1a;zone_policy=bogus;", ErrorKind.INVALID_ZONE_POLICY);

        // Invalid target and zone.
        assertFails("wss::discovery=c1:9093;target=leader;", ErrorKind.INVALID_TARGET);
        assertFails("wss::discovery=c1:9093;zone=EU-WEST-1A;", ErrorKind.INVALID_ZONE);
        assertFails("wss::discovery=c1:9093;zone=-bad;", ErrorKind.INVALID_ZONE);
        assertFails("wss::discovery=c1:9093;zone=" + repeat('a', 65) + ";", ErrorKind.INVALID_ZONE);

        // tls_roots_password without explicit discovery_tls_roots rejected on unified parser.
        assertSenderFails("wss::discovery=c1:9093;tls_roots=/store.jks;tls_roots_password=secret;", ErrorKind.CONFLICTING_KEYS);

        // Duplicate coordinator address rejected (including case-insensitive DNS and canonical IPv6).
        assertFails("wss::discovery=c1:9093,C1:9093;", ErrorKind.DUPLICATE_ADDR);
        assertFails("wss::discovery=[2001:0db8::1]:9093,[2001:db8::1]:9093;", ErrorKind.DUPLICATE_ADDR);
    }

    @Test
    public void testUnknownDuplicateAndMissingKeysRejected() {
        String base = "wss::discovery=c1:9093;discovery_cluster=prod;discovery_authority=" + AUTH_UUID + ";";

        ManagedDiscoveryConfigException unk = assertFails(base + "extra_key=1;", ErrorKind.UNKNOWN_KEY);
        Assert.assertEquals("extra_key", unk.getDetailKey());

        ManagedDiscoveryConfigException dup = assertFails(base + "discovery_cluster=prod;", ErrorKind.DUPLICATE_KEY);
        Assert.assertEquals("discovery_cluster", dup.getDetailKey());
        assertSenderFails(base + "discovery_cluster=prod;", ErrorKind.DUPLICATE_KEY);
        assertQueryFails(base + "discovery_cluster=prod;", ErrorKind.DUPLICATE_KEY);

        // Missing discovery= required key.
        assertFails("wss::discovery_cluster=prod;", ErrorKind.MISSING_REQUIRED_KEY);

        // Empty value rejected.
        assertFails("wss::discovery=c1:9093;discovery_cluster=;", ErrorKind.EMPTY_VALUE);
        assertSenderFails("wss::discovery=c1:9093;discovery_cluster=;", ErrorKind.EMPTY_VALUE);
    }

    @Test
    public void testInlinePemSecretsRejected() {
        String[] pemPayloads = {
                "-----BEGIN PRIVATE KEY-----MIIB...",
                "-----BEGIN RSA PRIVATE KEY-----abc",
                "-----BEGIN CERTIFICATE-----xyz",
                "foo-----END PRIVATE KEY-----bar"
        };
        for (String option : new String[]{"discovery", "discovery_cluster", "discovery_tls_key", "tls_roots", "extra_key"}) {
            assertFailsWithoutSecret(option, () -> DiscoveryConnectConfig.parse(connectString(option, pemPayloads[2])),
                    null, ErrorKind.INLINE_SECRET_FORBIDDEN, option,
                    "inline secret or PEM material is forbidden in key '" + option
                            + "'; discovery_tls_roots, discovery_tls_cert, discovery_tls_key, and tls_roots take file paths");
        }
        for (int i = 0; i < pemPayloads.length; i++) {
            String raw = "wss::discovery=c1:9093;discovery_tls_cert=/c;discovery_tls_key=" + pemPayloads[i] + ";";
            ManagedDiscoveryConfigException ex = assertFails(raw, ErrorKind.INLINE_SECRET_FORBIDDEN);
            Assert.assertEquals("discovery_tls_key", ex.getDetailKey());
            assertSenderFails(raw, ErrorKind.INLINE_SECRET_FORBIDDEN);
            assertQueryFails(raw, ErrorKind.INLINE_SECRET_FORBIDDEN);
        }
    }

    @Test
    public void testLengthControlCharAndWhitespaceBoundaries() {
        StringBuilder pad = new StringBuilder();
        for (int i = 0; i < DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES; i++) {
            pad.append('a');
        }
        String oversized = "wss::discovery=c1:9093;discovery_tls_roots=/" + pad + ";";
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
            addrsBuilder.append("coord-node-").append(i).append(".very-long-domain-name.internal:9093");
        }
        String base4096 = "wss::discovery=" + addrsBuilder + ";discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=/" + p900 + ";discovery_tls_cert=/" + p900b + ";discovery_tls_key=/" + p900c
                + ";discovery_identity=";
        int remaining = DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES - base4096.length() - 1;
        int extraRoots = Math.min(100, remaining);
        remaining -= extraRoots;
        int extraCert = Math.min(100, remaining);
        remaining -= extraCert;
        int extraKey = Math.min(100, remaining);
        remaining -= extraKey;
        Assert.assertTrue("expected remaining in 1..256, got " + remaining, remaining >= 1 && remaining <= 256);
        String exact4096 = "wss::discovery=" + addrsBuilder + ";discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=/" + p900 + repeat('r', extraRoots)
                + ";discovery_tls_cert=/" + p900b + repeat('t', extraCert)
                + ";discovery_tls_key=/" + p900c + repeat('k', extraKey)
                + ";discovery_identity=" + repeat('x', remaining) + ";";
        Assert.assertEquals(DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES, exact4096.length());
        DiscoveryConnectConfig parsed4096 = DiscoveryConnectConfig.parse(exact4096);
        Assert.assertEquals(16, parsed4096.addrs().size());

        // 4097 bytes rejected.
        String exact4097 = "wss::discovery=" + addrsBuilder + ";discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=/" + p900 + repeat('r', extraRoots)
                + ";discovery_tls_cert=/" + p900b + repeat('t', extraCert)
                + ";discovery_tls_key=/" + p900c + repeat('k', extraKey)
                + ";discovery_identity=" + repeat('x', remaining + 1) + ";";
        Assert.assertEquals(DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES + 1, exact4097.length());
        assertFails(exact4097, ErrorKind.TOO_LONG);

        // Control bytes rejected.
        String[] badControls = {"\0", "\n", "\r", "\t", "\u001f", "\u007f"};
        for (int i = 0; i < badControls.length; i++) {
            String s = "wss::discovery=c1:9093;discovery_tls_roots=/ca" + badControls[i] + ";";
            assertFails(s, ErrorKind.CONTROL_CHARACTER);
        }

        // Leading/trailing whitespace rejected.
        assertFails("wss::discovery=c1:9093;discovery_tls_roots= /ca;", ErrorKind.INVALID_SYNTAX);
        assertFails("wss::discovery=c1:9093;discovery_tls_roots=/ca ;", ErrorKind.INVALID_SYNTAX);
        assertFails("wss:: discovery=c1:9093;", ErrorKind.INVALID_SYNTAX);
    }

    @Test
    public void testAddrListBoundsAndMalformedEndpoints() {
        StringBuilder addrs16 = new StringBuilder();
        for (int i = 1; i <= 16; i++) {
            if (i > 1) {
                addrs16.append(',');
            }
            addrs16.append("c").append(i).append(".prod:9093");
        }
        Assert.assertEquals(16, DiscoveryConnectConfig.parse("wss::discovery=" + addrs16 + ";").addrs().size());
        assertFails("wss::discovery=" + addrs16 + ",c17.prod:9093;", ErrorKind.TOO_MANY_ADDRS);

        String[] badAddrs = {
                "c1:0",
                "c1:09093",
                "c1:65536",
                "c1",
                "wss://c1:9093",
                "c1:9093/v1/discovery",
                "c1:9093?foo=1",
                "coord_1:9093",
                "user@c1:9093",
                "1.2.3.999:9093",
                "10.0.0.256:9093",
                "1.2.3:9093",
                "c1.2:9093",
                "12:9093",
                "c1.prod.:9093",
                "c1..prod:9093",
                "c1:90l3",
                "c1:+9093",
                repeat('a', 64) + ":9093",
                repeat("a.", 126) + "ab:9093",
                "[::ffff:10.0.0.1]:9093",
                "2001:db8::1:9093",
                "01.2.3.4:9093",
                "::1:9093",
                "[::1]",
                "[::1]:0",
                "[::1%eth0]:9093",
                "[127.0.0.1]:9093",
                "c1:9093,",
                ",c1:9093",
                "-bad.prod:9093",
                "bad-.prod:9093",
                ".bad.prod:9093"
        };
        for (int i = 0; i < badAddrs.length; i++) {
            String badAddr = badAddrs[i];
            int entry = "c1:9093,".equals(badAddr) ? 2 : 1;
            assertAddressRefused(badAddr, null, entry);
            assertAddressRefused("c0:9093," + badAddr, null, entry + 1);
            if (badAddr.indexOf(',') < 0) {
                assertFailsWithoutSecret(badAddr, () -> DiscoveryConnectConfig.HostPort.parse(badAddr), null,
                        ErrorKind.INVALID_ADDR, "discovery", addressRefused(1));
            }
        }
        for (String good : new String[]{"c1:1", "c1:65535", "10.0.0.255:9093", "0.0.0.0:9093", "1a:9093", "c1.2b:9093", "c--1.2-3:9093",
                repeat('a', 63) + ":9093", repeat("a.", 126) + "a:9093", "[::1]:9093"}) {
            Assert.assertEquals(good, DiscoveryConnectConfig.HostPort.parse(good).toString());
        }
        Assert.assertEquals("c1.prod:9093", DiscoveryConnectConfig.HostPort.parse("C1.prod:9093").toString());
        Assert.assertEquals("[2001:db8::1]:9093", DiscoveryConnectConfig.HostPort.parse("[2001:DB8::1]:9093").toString());
        for (String nothing : new String[]{null, ""}) {
            assertFailsWithoutSecret("no address", () -> DiscoveryConnectConfig.HostPort.parse(nothing), null,
                    ErrorKind.INVALID_ADDR, "discovery", addressRefused(1));
        }
        assertAddressRefused(addrs16 + ",", null, 17);
        assertFails(connectString("discovery", addrs16 + ",c1"), ErrorKind.TOO_MANY_ADDRS);
    }

    @Test
    public void testStaleAfterMsAndUuidBounds() {
        String[] badMs = {"0", "01", "030000", "+5", "3600001", "-1", "abc", "00", "99999999999999999999", "999999999999999999999"};
        for (int i = 0; i < badMs.length; i++) {
            final String bad = badMs[i];
            assertFailsWithoutSecret(bad,
                    () -> DiscoveryConnectConfig.parse(connectString("discovery_stale_after_ms", bad)),
                    null, ErrorKind.INVALID_STALE_AFTER_MS, "discovery_stale_after_ms", STALE_AFTER_REFUSED);
        }

        DiscoveryConnectConfig min = DiscoveryConnectConfig.parse("wss::discovery=c1:9093;discovery_stale_after_ms=1;");
        Assert.assertEquals(Long.valueOf(1L), min.staleAfterMs());
        DiscoveryConnectConfig max = DiscoveryConnectConfig.parse("wss::discovery=c1:9093;discovery_stale_after_ms=3600000;");
        Assert.assertEquals(Long.valueOf(3_600_000L), max.staleAfterMs());

        assertFailsWithoutSecret("upper case",
                () -> DiscoveryConnectConfig.parse(connectString("discovery_authority", "11111111-1111-4111-8111-11111111111A")),
                null, ErrorKind.INVALID_AUTHORITY, null, AUTHORITY_REFUSED);
        assertFails("wss::discovery=c1:9093;discovery_authority=not-a-uuid;", ErrorKind.INVALID_AUTHORITY);
    }

    @Test
    public void testOrdinaryDirectStringsUseStandardParser() {
        String[][] cases = {
                {"http::addr=localhost:9000;cluster=x;", "unknown configuration key [key=cluster]"},
                {"wss::addr=localhost:9000;cluster=x;", "unknown configuration key: cluster"},
                {"wss::addr=localhost:9000;authority=x;", "unknown configuration key: authority"},
                {"wss::addr=localhost:9000;tls_cert=/c;", "unknown configuration key: tls_cert"},
        };
        for (int i = 0; i < cases.length; i++) {
            try {
                Sender.builder(cases[i][0]);
                Assert.fail("expected Sender.builder to fail for: " + cases[i][0]);
            } catch (LineSenderException e) {
                Assert.assertEquals(cases[i][0], cases[i][1], e.getMessage());
            }
        }
    }

    @Test
    public void testSecretInPlaceOfANameOrValueIsNotShown() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("ca");
        CertAndKey rsa = ManagedTestPki.issueLeaf(ca, "rsa", null, null, null, true);
        String rsaKey = keyForms(rsa)[0][1];
        String onePemLine = ca.keyPem().replace("\n", "");
        String pemBody = keyForms(ca)[0][1].substring(0, 64);
        for (final String option : PATH_OPTIONS) {
            assertFailsWithoutSecret("RSA key in " + option, () -> DiscoveryConnectConfig.parse(connectString(option, rsaKey)),
                    rsaKey, ErrorKind.INVALID_PATH, option,
                    "invalid path for key '" + option + "': path length must be 1..=1024 bytes");
            assertFailsWithoutSecret("PEM on one line in " + option, () -> DiscoveryConnectConfig.parse(connectString(option, onePemLine)),
                    pemBody, ErrorKind.INLINE_SECRET_FORBIDDEN, option,
                    "inline secret or PEM material is forbidden in key '" + option
                            + "'; discovery_tls_roots, discovery_tls_cert, discovery_tls_key, and tls_roots take file paths");
            final String pem = connectString(option, ca.keyPem());
            assertFailsWithoutSecret("PEM in " + option, () -> DiscoveryConnectConfig.parse(pem),
                    pemBody, ErrorKind.CONTROL_CHARACTER, null,
                    "control character is forbidden in connect string, at position " + pem.indexOf('\n'));
            for (String path : new String[]{"/a b", "/a~b", "/a\u00a0b"}) {
                Assert.assertNotNull(DiscoveryConnectConfig.parse(connectString(option, path)));
            }
        }
        String twoFiles = connectString("discovery_tls_key", hex(rsa.keyPem().getBytes(StandardCharsets.US_ASCII)) + rsaKey);
        assertFailsWithoutSecret("over 4,096 bytes", () -> DiscoveryConnectConfig.parse(twoFiles),
                rsaKey, ErrorKind.TOO_LONG, null, "connect string exceeds 4096 bytes");

        for (String[] form : keyForms(ca)) {
            final String key = form[1];
            assertFailsWithoutSecret("discovery, " + form[0], () -> DiscoveryConnectConfig.parse(connectString("discovery", key)),
                    key, ErrorKind.INVALID_ADDR, "discovery", addressRefused(1));
            assertAddressRefused(key + ":9093", key, 1);
            assertAddressRefused("c1:9093," + key, key, 2);
            assertAddressRefused(key + ",c1:9093", key, 1);
            assertFailsWithoutSecret(form[0], () -> DiscoveryConnectConfig.HostPort.parse(key), key,
                    ErrorKind.INVALID_ADDR, "discovery", addressRefused(1));
            assertFailsWithoutSecret("authority, " + form[0], () -> DiscoveryConnectConfig.parse(connectString("discovery_authority", key)),
                    key, ErrorKind.INVALID_AUTHORITY, null, AUTHORITY_REFUSED);
            assertFailsWithoutSecret("stale_after_ms, " + form[0], () -> DiscoveryConnectConfig.parse(connectString("discovery_stale_after_ms", key)),
                    key, ErrorKind.INVALID_STALE_AFTER_MS, "discovery_stale_after_ms", STALE_AFTER_REFUSED);
        }
        String colons = hexKey(true).replaceAll("..(?=.)", "$0:");
        assertAddressRefused(colons, colons, 1);

        String base64 = keyForms(ca)[0][1];
        String digits = hexKey(false);
        String letters = hexKey(true);
        assertFailsWithoutSecret("base64 as name", () -> DiscoveryConnectConfig.parse(connectString(base64, "1")),
                base64, ErrorKind.INVALID_SYNTAX, null, BAD_NAME);
        assertFailsWithoutSecret("hex as name", () -> DiscoveryConnectConfig.parse(connectString(digits, "1")),
                digits, ErrorKind.INVALID_SYNTAX, null, BAD_NAME);
        assertFailsWithoutSecret("no =", () -> DiscoveryConnectConfig.parse(connectString(null, null) + letters),
                letters, ErrorKind.INVALID_SYNTAX, null, "malformed attribute syntax: missing '=' in attribute segment");
        assertFailsWithoutSecret("no = before ;", () -> DiscoveryConnectConfig.parse(connectString(null, null) + letters + ';'),
                letters, ErrorKind.INVALID_SYNTAX, null, "malformed attribute syntax: unexpected ';' before '=' in attribute key");
        for (String value : new String[]{"1", "", " 1", "1 ", onePemLine}) {
            assertNameHidden(connectString(letters, value), letters);
        }
        assertNameHidden(connectString(letters, "1") + letters + "=2;", letters);

        String longest = letters.substring(0, 45);
        assertFailsWithoutSecret("45 characters", () -> DiscoveryConnectConfig.parse(connectString(longest, "1")),
                null, ErrorKind.UNKNOWN_KEY, longest, "unknown key '" + longest + "'");
        assertNameHidden(connectString(letters.substring(0, 46), "1"), letters.substring(0, 46));
        assertFailsWithoutSecret("unknown name", () -> DiscoveryConnectConfig.parse(connectString("extra_key", "1")),
                null, ErrorKind.UNKNOWN_KEY, "extra_key", "unknown key 'extra_key'");
        assertFailsWithoutSecret("duplicate name", () -> DiscoveryConnectConfig.parse(connectString(null, null) + "discovery_cluster=x;"),
                null, ErrorKind.DUPLICATE_KEY, "discovery_cluster", "duplicate key 'discovery_cluster'");

        String tail = connectString(null, null).substring("wss".length());
        assertFailsWithoutSecret("scheme", () -> DiscoveryConnectConfig.parse(letters + tail),
                letters, ErrorKind.UNSUPPORTED_SCHEME, null, "unsupported scheme (expected 'wss')");
        assertFailsWithoutSecret("scheme of 46 characters", () -> DiscoveryConnectConfig.parse(letters.substring(0, 46) + tail),
                letters.substring(0, 46), ErrorKind.UNSUPPORTED_SCHEME, null, "unsupported scheme (expected 'wss')");
        assertFailsWithoutSecret("scheme of 45 characters", () -> DiscoveryConnectConfig.parse(longest + tail),
                null, ErrorKind.UNSUPPORTED_SCHEME, longest, "unsupported scheme '" + longest + "' (expected 'wss')");
        assertFailsWithoutSecret("scheme that starts with a digit", () -> DiscoveryConnectConfig.parse(digits + tail),
                digits, ErrorKind.INVALID_SCHEME, null, "invalid scheme syntax");
    }

    @Test
    public void testToStringShowsNoValueThatCanBeAKey() throws Exception {
        String key = keyForms(ManagedTestPki.createCa("ca"))[0][1];
        for (String option : new String[]{"discovery_cluster", "discovery_tls_roots", "discovery_tls_cert", "discovery_tls_key", "discovery_identity", "tls_roots"}) {
            String rendered = DiscoveryConnectConfig.parse(connectString(option, key)).toString();
            Assert.assertFalse("secret leaked in toString for " + option + ": " + rendered, rendered.contains(key));
        }
        Assert.assertEquals(key, DiscoveryConnectConfig.parse(connectString("discovery_cluster", key)).discoveryCluster());

        String namespace = "sha256:" + String.format("%064d", 1);
        Assert.assertEquals(
                "ManagedScope{authorityId='" + AUTH_UUID + "', storageNamespace='" + namespace + "'}",
                new ManagedScope(AUTH_UUID, key, namespace).toString()
        );
    }

    @Test
    public void testRandomMalformedInputsNeverThrowUnexpectedExceptions() {
        Random rnd = new Random(0x5EED_C0FFEEL);
        String alphabet = "wss::discovery=c1:9093;,[]0123456789abcdef-\t\n\r\0 /?@#";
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
        return "invalid coordinator address: entry " + entry + " of discovery is not host:port or [ipv6]:port;"
                + " a host is an IPv4 address or a name of up to 253 characters, a name has no dot at either end,"
                + " each part between dots has 1 to 63 characters a-z, A-Z, 0-9 or '-' and no '-' at either end,"
                + " and the last part is not a number; an IPv6 address has no zone and is not IPv4-mapped;"
                + " a port is a number from 1 to 65535, only digits; numbers have no extra zero in front";
    }

    private static void assertAddressRefused(String addr, String secret, int entry) {
        assertFailsWithoutSecret(addr, () -> DiscoveryConnectConfig.parse(connectString("discovery", addr)),
                secret, ErrorKind.INVALID_ADDR, "discovery", addressRefused(entry));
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
        assertFailsWithoutSecret(raw, () -> DiscoveryConnectConfig.parse(raw), name, ErrorKind.UNKNOWN_KEY, null,
                "unknown key at position " + raw.indexOf(name)
                        + ": its name of " + name.length() + " characters is not shown, it may be a secret");
    }

    private static ManagedDiscoveryConfigException assertQuestDbFails(String raw, ErrorKind expectedKind) {
        try {
            QuestDB.builder().fromConfig(raw).build().close();
            Assert.fail("expected QuestDB.builder().fromConfig to fail with " + expectedKind + " for: " + raw);
            return null;
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(raw, expectedKind, e.getErrorKind());
            return e;
        } catch (Exception e) {
            Assert.fail("expected ManagedDiscoveryConfigException(" + expectedKind + ") for [" + raw + "], got " + e);
            return null;
        }
    }

    private static ManagedDiscoveryConfigException assertQueryFails(String raw, ErrorKind expectedKind) {
        try {
            QwpQueryClient.fromConfig(raw);
            Assert.fail("expected QwpQueryClient.fromConfig to fail with " + expectedKind + " for: " + raw);
            return null;
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(raw, expectedKind, e.getErrorKind());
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
