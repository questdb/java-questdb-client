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
import io.questdb.client.QuestDBBuilder;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.impl.ConfigErrorText;
import io.questdb.client.impl.ConfigSchema;
import io.questdb.client.impl.ConfigString;
import io.questdb.client.impl.ConfigView;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Cross-language contract and reconciliation guard tests (#368) verifying exact parity between
 * {@code qwp-connect-string-contract.json}, {@link ConfigSchema}, {@link ConfigView},
 * {@link ConfigString}, {@link DiscoveryConnectConfig}, {@link Sender}, {@link QwpQueryClient},
 * and {@link QuestDB}.
 */
public class QwpConnectStringContractTest {

    private static final String CONTRACT_RESOURCE =
            "/io/questdb/client/test/cutlass/qwp/client/managed/qwp-connect-string-contract.json";

    @SuppressWarnings("unchecked")
    @Test
    public void testContractSchemaLimitsAndRelocatedHintsMatchExactly() throws Exception {
        Map<String, Object> contract = loadContract();
        Map<String, Object> limits = (Map<String, Object>) contract.get("limits");

        Assert.assertEquals(toLong(limits.get("max_discovery_only_bytes")), DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES);
        Assert.assertEquals(toLong(limits.get("max_unified_bytes")), DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES);
        Assert.assertEquals(toLong(limits.get("max_coordinator_addrs")), DiscoveryConnectConfig.MAX_COORDINATOR_ADDRS);
        Assert.assertEquals(toLong(limits.get("max_file_path_bytes")), DiscoveryConnectConfig.MAX_FILE_PATH_BYTES);
        Assert.assertEquals(toLong(limits.get("max_cluster_bytes")), DiscoveryConnectConfig.MAX_CLUSTER_BYTES);
        Assert.assertEquals(toLong(limits.get("max_identity_bytes")), DiscoveryConnectConfig.MAX_IDENTITY_BYTES);
        Assert.assertEquals(toLong(limits.get("max_zone_bytes")), DiscoveryConnectConfig.MAX_ZONE_BYTES);
        Assert.assertEquals(toLong(limits.get("max_stale_after_ms")), DiscoveryConnectConfig.MAX_STALE_AFTER_MS);
        Assert.assertEquals(45L, toLong(limits.get("max_shown_key_name_length")));

        // Verify discovery_keys matches DiscoveryConnectConfig.discoveryKeyNames() 1-to-1 (catches M4 omissions).
        List<String> contractDiscKeys = (List<String>) contract.get("discovery_keys");
        Set<String> expectedDiscKeys = new HashSet<String>(contractDiscKeys);
        Assert.assertEquals(
                "contract discovery_keys must match DiscoveryConnectConfig.discoveryKeyNames() 1-to-1",
                expectedDiscKeys,
                DiscoveryConnectConfig.discoveryKeyNames()
        );

        // Verify secret_value_keys matches all entries marked secret=true in contract.keys.
        List<String> contractSecretKeys = (List<String>) contract.get("secret_value_keys");
        Set<String> expectedSecretKeys = new HashSet<String>(contractSecretKeys);

        // Verify swallowed_secret_options are all caught by ConfigErrorText.checkSeparated.
        List<String> contractSwallowed = (List<String>) contract.get("swallowed_secret_options");
        Assert.assertFalse(contractSwallowed.isEmpty());
        for (String opt : contractSwallowed) {
            try {
                ConfigErrorText.checkSeparated("sf_dir", "/var/sf " + opt + "=SECRET_VAL");
                Assert.fail("expected ConfigErrorText.checkSeparated to reject swallowed option: " + opt);
            } catch (IllegalArgumentException e) {
                Assert.assertTrue(e.getMessage().contains(opt));
                Assert.assertFalse(e.getMessage().contains("SECRET_VAL"));
            }
        }

        List<Map<String, Object>> contractKeys = (List<Map<String, Object>>) contract.get("keys");
        Map<String, Map<String, Object>> byName = new HashMap<String, Map<String, Object>>();
        Set<String> secretMarkedKeys = new HashSet<String>();
        for (Map<String, Object> entry : contractKeys) {
            String name = (String) entry.get("name");
            Assert.assertNull("duplicate contract key: " + name, byName.put(name, entry));
            if (Boolean.TRUE.equals(entry.get("secret"))) {
                secretMarkedKeys.add(name);
            }
        }
        Assert.assertEquals("secret_value_keys must match keys[].secret", expectedSecretKeys, secretMarkedKeys);

        Set<String> schemaNames = new HashSet<String>();
        for (ConfigSchema.KeySpec spec : ConfigSchema.all()) {
            Assert.assertTrue("duplicate ConfigSchema key: " + spec.name(), schemaNames.add(spec.name()));
            Map<String, Object> entry = byName.get(spec.name());
            Assert.assertNotNull("ConfigSchema key missing from shared contract fixture: " + spec.name(), entry);
            Assert.assertEquals("canonical mismatch for " + spec.name(), entry.get("canonical"), spec.canonical());
            Assert.assertEquals(
                    "side mismatch for " + spec.name(),
                    entry.get("side"),
                    spec.side().name().toLowerCase(Locale.ROOT)
            );
            String expectedCategory = "addr".equals(spec.name())
                    ? "direct_addr"
                    : (expectedDiscKeys.contains(spec.name()) ? "discovery" : "data_plane");
            Assert.assertEquals("category mismatch for " + spec.name(), expectedCategory, entry.get("category"));
        }
        Assert.assertEquals("contract key count must match ConfigSchema exactly", byName.size(), schemaNames.size());

        Map<String, Object> relocated = (Map<String, Object>) contract.get("relocated_legacy_keys");
        for (Map.Entry<String, Object> e : relocated.entrySet()) {
            Assert.assertEquals(
                    "relocated hint mismatch for " + e.getKey(),
                    e.getValue(),
                    ConfigView.relocatedHint(e.getKey())
            );
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testContractGoldenVectorsAcrossDiscoveryOnlyAndUnifiedEntryPoints() throws Exception {
        Map<String, Object> contract = loadContract();
        Map<String, Object> relocated = (Map<String, Object>) contract.get("relocated_legacy_keys");
        List<Map<String, Object>> vectors = (List<Map<String, Object>>) contract.get("golden_vectors");
        Assert.assertFalse(vectors.isEmpty());

        for (Map<String, Object> vec : vectors) {
            String id = (String) vec.get("id");
            String input = (String) vec.get("input");
            String expectedDiscoveryOnly = (String) vec.get("discovery_only");
            String expectedUnified = (String) vec.get("unified");
            boolean offlineOnly = Boolean.TRUE.equals(vec.get("offline_only"));

            if ("ok".equals(expectedDiscoveryOnly)) {
                DiscoveryConnectConfig discOnly = DiscoveryConnectConfig.parse(input);
                Assert.assertNotNull("discovery_only expected ok for " + id, discOnly);
                if ("ok".equals(expectedUnified)) {
                    Assert.assertEquals(
                            "discovery_only vs parseUnified config mismatch for " + id,
                            discOnly,
                            DiscoveryConnectConfig.parseUnified(input)
                    );
                }
            } else {
                assertDiscoveryOnlyError(id, input, expectedDiscoveryOnly, relocated);
            }

            if ("ok".equals(expectedUnified)) {
                DiscoveryConnectConfig unified = DiscoveryConnectConfig.parseUnified(input);
                Assert.assertNotNull("unified expected ok for " + id, unified);

                // Exercise the REAL Sender, QwpQueryClient, and QuestDBBuilder validators (not a tautology).
                ConfigString cs = ConfigString.parse(input);
                ConfigView view = new ConfigView(cs);
                boolean tls = "wss".equals(cs.schema());
                Sender.LineSenderBuilder.validateWsConfigSyntax(input);
                QwpQueryClient.validateConfigSyntax(cs, view, tls);
                if (!offlineOnly) {
                    QwpQueryClient.validateConfig(cs, view, tls);
                    // Only build QuestDB when no fake disk PEM path is specified; otherwise
                    // SharedDiscoveryHub legitimately tries to open the PEM file from disk.
                    if (!view.has("discovery_tls_roots") && !view.has("discovery_tls_cert") && !view.has("tls_roots")) {
                        try (QuestDB db = QuestDB.builder().fromConfig(input).senderPoolMin(0).queryPoolMin(0).build()) {
                            Assert.assertNotNull("QuestDB build expected ok for " + id, db);
                        }
                    }
                }
            } else {
                assertUnifiedError(id, input, expectedUnified, relocated);
                // Also verify QuestDB.builder() / Sender / QwpQueryClient reject every non-ok unified vector
                // (proving guards in fromConfigView, Sender, and QwpQueryClient directly — not only parseUnified).
                assertQuestDbOrClientRejects(id, input);
            }
        }
    }

    @Test
    public void testFromConfigViewGuardsDirectlyAcrossAll13DiscoveryKeysAndDataPlanePem() {
        // M1 regression guard: inline PEM in non-discovery data-plane keys MUST be rejected directly by
        // fromConfigView, Sender.builder, QwpQueryClient.fromConfig, and QuestDB.builder — not just parseUnified!
        String[] dataPlanePemSamples = {
                "wss::discovery=coord-1.prod:9093;sf_dir=-----BEGIN PRIVATE KEY-----;",
                "wss::discovery=coord-1.prod:9093;client_id=-----END CERTIFICATE-----;"
        };
        for (String raw : dataPlanePemSamples) {
            ConfigString cs = ConfigString.parse(raw);
            try {
                DiscoveryConnectConfig.fromConfigView(cs, new ConfigView(cs), true);
                Assert.fail("fromConfigView must reject inline PEM in data-plane key: " + raw);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.INLINE_SECRET_FORBIDDEN, e.getErrorKind());
                Assert.assertFalse(e.getMessage().contains("-----BEGIN"));
                Assert.assertFalse(e.getMessage().contains("-----END"));
            }
            try {
                Sender.builder(raw);
                Assert.fail("Sender.builder must reject inline PEM in data-plane key: " + raw);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.INLINE_SECRET_FORBIDDEN, e.getErrorKind());
            }
            try {
                QwpQueryClient.fromConfig(raw).close();
                Assert.fail("QwpQueryClient.fromConfig must reject inline PEM in data-plane key: " + raw);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.INLINE_SECRET_FORBIDDEN, e.getErrorKind());
            }
            try {
                QuestDB.builder().fromConfig(raw).senderPoolMin(0).queryPoolMin(0).build().close();
                Assert.fail("QuestDB.builder must reject inline PEM in data-plane key: " + raw);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.INLINE_SECRET_FORBIDDEN, e.getErrorKind());
            }
        }

        // M4 regression guard: duplicate-key, empty-value, and edge-whitespace rejection across ALL 13
        // discovery keys via fromConfigView, Sender.builder, QwpQueryClient.fromConfig, and QuestDB.builder.
        String[][] all13Samples = {
                {"discovery", "coord-1.prod:9093", "coord-2.prod:9093"},
                {"discovery_cluster", "prod-a", "prod-b"},
                {"discovery_authority", "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"},
                {"discovery_tls_roots", "/etc/qdb/ca1.pem", "/etc/qdb/ca2.pem"},
                {"discovery_tls_cert", "/etc/qdb/c1.pem", "/etc/qdb/c2.pem"},
                {"discovery_tls_key", "/etc/qdb/k1.pem", "/etc/qdb/k2.pem"},
                {"discovery_identity", "spiffe://prod/a", "spiffe://prod/b"},
                {"discovery_stale_after_ms", "15000", "30000"},
                {"tls_roots", "/etc/qdb/q1.pem", "/etc/qdb/q2.pem"},
                {"tls_verify", "on", "on"},
                {"target", "primary", "replica"},
                {"zone", "eu-west-1a", "eu-west-1b"},
                {"zone_policy", "prefer", "strict"}
        };
        Assert.assertEquals(13, all13Samples.length);

        for (String[] entry : all13Samples) {
            String key = entry[0];
            String v1 = entry[1];
            String v2 = entry[2];
            String prefix = "discovery".equals(key) ? "wss::" : "wss::discovery=coord-1.prod:9093;";

            // 1. Duplicate key rejected on fromConfigView, Sender, QwpQueryClient, QuestDB.
            String dup = prefix + key + "=" + v1 + ";" + key + "=" + v2 + ";";
            assertAllUnifiedEntryPointsFailWithKind(dup, ErrorKind.DUPLICATE_KEY);

            // 2. Empty value rejected on fromConfigView, Sender, QwpQueryClient, QuestDB.
            String empty = prefix + key + "=;";
            assertAllUnifiedEntryPointsFailWithKind(empty, ErrorKind.EMPTY_VALUE);

            // 3. M2 regression guard: leading/trailing whitespace rejected on ALL 13 discovery keys
            //    (critically tls_roots / discovery_tls_roots where validateFilePath allows interior spaces,
            //    and zone/target/zone_policy after validateZoneFlexible removal).
            String leadingWs = prefix + key + "= " + v1 + ";";
            String trailingWs = prefix + key + "=" + v1 + " ;";
            assertAllUnifiedEntryPointsFailWithKind(leadingWs, ErrorKind.INVALID_SYNTAX);
            assertAllUnifiedEntryPointsFailWithKind(trailingWs, ErrorKind.INVALID_SYNTAX);
        }

        // Also test reversed tls_verify=on;tls_verify=unsafe_off; bypass attempt.
        assertAllUnifiedEntryPointsFailWithKind(
                "wss::discovery=coord-1.prod:9093;tls_verify=on;tls_verify=unsafe_off;",
                ErrorKind.DUPLICATE_KEY
        );
    }

    @Test
    public void testUnifiedLengthCapAndMultiByteUtf8AndLazyConnectManagedDiscovery() throws Exception {
        // 1. Exact 16,384-byte ASCII unified string with lazy_connect=true accepted across all unified entrypoints.
        String prefix = "wss::discovery=coord-1.prod.internal:9093;lazy_connect=true;token=";
        String suffix = ";";
        int exact16384TokenLen = DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES - prefix.length() - suffix.length();
        String exact16384 = prefix + repeat('t', exact16384TokenLen) + suffix;
        Assert.assertEquals(DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES, exact16384.length());
        Assert.assertEquals(DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES, ConfigString.utf8ByteLength(exact16384));

        try {
            DiscoveryConnectConfig.parse(exact16384);
            Assert.fail("expected discovery-only parse to reject 16,384-byte string");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.TOO_LONG, e.getErrorKind());
        }

        DiscoveryConnectConfig parsed = DiscoveryConnectConfig.parseUnified(exact16384);
        Assert.assertEquals(1, parsed.discoveryAddrs().size());
        ConfigString cs16384 = ConfigString.parse(exact16384);
        Assert.assertEquals(DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES, cs16384.rawUtf8Bytes());
        Assert.assertEquals(parsed, DiscoveryConnectConfig.fromConfigView(cs16384, new ConfigView(cs16384), true));
        Assert.assertNotNull(Sender.builder(exact16384));
        try (QwpQueryClient qc = QwpQueryClient.fromConfig(exact16384)) {
            Assert.assertNotNull(qc);
        }

        // M6 regression guard: real QuestDB.connect with default senderPoolMin=1 + lazy_connect=true
        // on an unreachable managed discovery coordinator at exact 16,384 bytes MUST defer initial
        // connect asynchronously (not fail-fast) and allow borrowing a sender without throwing!
        int unusedPort = findUnusedLoopbackPort();
        String liveLazyPrefix = "wss::discovery=127.0.0.1:" + unusedPort
                + ";lazy_connect=true;reconnect_max_duration_millis=200;reconnect_initial_backoff_millis=10;"
                + "reconnect_max_backoff_millis=50;close_flush_timeout_millis=0;token=";
        int liveTokenLen = DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES - liveLazyPrefix.length() - 1;
        String exact16384LiveLazy = liveLazyPrefix + repeat('t', liveTokenLen) + ";";
        Assert.assertEquals(DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES, exact16384LiveLazy.length());
        try (QuestDB db = QuestDB.connect(exact16384LiveLazy)) {
            try (Sender sender = db.borrowSender()) {
                sender.table("lazy_managed_cap_check").longColumn("v", 1).atNow();
            }
        }

        // 2. 16,385-byte ASCII rejected across all unified entrypoints (including null-cs view.source() fallback).
        String over16385 = prefix + repeat('t', exact16384TokenLen + 1) + suffix;
        Assert.assertEquals(DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES + 1, over16385.length());
        assertAllUnifiedEntryPointsFailWithKind(over16385, ErrorKind.TOO_LONG);
        ConfigString cs16385 = ConfigString.parse(over16385);
        try {
            DiscoveryConnectConfig.fromConfigView(null, new ConfigView(cs16385), true);
            Assert.fail("expected fromConfigView(null, view, true) to enforce view.source().rawUtf8Bytes()");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.TOO_LONG, e.getErrorKind());
        }

        // 3. M3 regression guard: multi-byte UTF-8 > 16,384 bytes (char count < 16,384) rejected across
        //    ConfigString.parse().rawUtf8Bytes(), parseUnified, fromConfigView, Sender, QwpQueryClient, QuestDB!
        String mbPrefix = "wss::discovery=c1:9093;client_id=";
        int charsForOverCap = (DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES - mbPrefix.length() - 1) / 2 + 1;
        String mbOver = mbPrefix + repeat('\u00e9', charsForOverCap) + ";";
        Assert.assertTrue("char length should be below cap", mbOver.length() < DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES);
        int expectedUtf8 = mbOver.getBytes(StandardCharsets.UTF_8).length;
        Assert.assertTrue("utf8 bytes should exceed cap", expectedUtf8 > DiscoveryConnectConfig.MAX_UNIFIED_CONNECT_STRING_BYTES);
        Assert.assertEquals("ConfigString.parse().rawUtf8Bytes() must store UTF-8 byte count, not UTF-16 char count",
                expectedUtf8, ConfigString.parse(mbOver).rawUtf8Bytes());
        assertAllUnifiedEntryPointsFailWithKind(mbOver, ErrorKind.TOO_LONG);

        // Multi-byte UTF-8 > 4,096 bytes also rejected on standalone DiscoveryConnectConfig.parse.
        String discMbPrefix = "wss::discovery=c1:9093;discovery_tls_roots=/";
        int discMbChars = (DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES - discMbPrefix.length() - 1) / 2 + 1;
        String discMbOver = discMbPrefix + repeat('\u00e9', discMbChars) + ";";
        Assert.assertTrue(discMbOver.length() < DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES);
        Assert.assertTrue(discMbOver.getBytes(StandardCharsets.UTF_8).length > DiscoveryConnectConfig.MAX_CONNECT_STRING_BYTES);
        try {
            DiscoveryConnectConfig.parse(discMbOver);
            Assert.fail("expected multi-byte UTF-8 discovery-only string > 4096 bytes to fail TOO_LONG");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.TOO_LONG, e.getErrorKind());
        }
    }

    @Test
    public void testSenderBuilderManagedDiscoveryRejectsDataPlaneKeysWithActionableError() {
        String[] dataPlaneSamples = {
                "wss::discovery=coord-1:9093;failover=on;",
                "wss::discovery=coord-1:9093;request_durable_ack=on;",
                "wss::discovery=coord-1:9093;sf_dir=/var/lib/sf;",
                "wss::discovery=coord-1:9093;initial_connect_retry=async;",
                "wss::discovery=coord-1:9093;lazy_connect=true;",
                "wss::discovery=coord-1:9093;username=alice;password=secret;",
                "wss::discovery=coord-1:9093;token=my-secret-token;"
        };
        for (String sample : dataPlaneSamples) {
            try {
                Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(sample);
                Assert.fail("expected managedDiscovery to reject data-plane keys in: " + sample);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(sample, ErrorKind.DATA_PLANE_KEY_NOT_ALLOWED, e.getErrorKind());
                Assert.assertNotNull(e.getDetailKey());
                Assert.assertTrue(e.getMessage().contains("Sender.fromConfig"));
                Assert.assertFalse("must not leak secret values", e.getMessage().contains("my-secret-token"));
                Assert.assertFalse("must not leak password values", e.getMessage().contains("secret"));
            }

            try {
                ManagedDiscoveryClient.fromConfig(sample);
                Assert.fail("expected ManagedDiscoveryClient.fromConfig to reject data-plane keys");
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.DATA_PLANE_KEY_NOT_ALLOWED, e.getErrorKind());
            }
            try {
                CoordinatorDiscoveryConfig.fromConnectString(sample);
                Assert.fail("expected CoordinatorDiscoveryConfig.fromConnectString to reject data-plane keys");
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(ErrorKind.DATA_PLANE_KEY_NOT_ALLOWED, e.getErrorKind());
            }

            Assert.assertNotNull(Sender.builder(sample));
        }

        // Relocated legacy key surfaces the actionable hint in both parse() and parseUnified().
        try {
            DiscoveryConnectConfig.parse("wss::discovery=coord-1:9093;retry_timeout=5000;");
            Assert.fail("expected retry_timeout rejection in parse");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.UNKNOWN_KEY, e.getErrorKind());
            Assert.assertEquals("retry_timeout", e.getDetailKey());
            Assert.assertTrue(e.getMessage().contains("reconnect_max_duration_millis"));
        }
        try {
            DiscoveryConnectConfig.parseUnified("wss::discovery=coord-1:9093;retry_timeout=5000;");
            Assert.fail("expected retry_timeout rejection in parseUnified");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.UNKNOWN_KEY, e.getErrorKind());
            Assert.assertEquals("retry_timeout", e.getDetailKey());
            Assert.assertTrue(e.getMessage().contains("reconnect_max_duration_millis"));
        }
    }

    @Test
    public void testIdentity1028Idna2008Punycode0xHostAndParseUnifiedSecretRedactionAndEdgeBranches() {
        String id257 = "spiffe://prod.example/" + repeat('a', 257 - "spiffe://prod.example/".length());
        String id1028 = "spiffe://prod.example/" + repeat('b', 1_028 - "spiffe://prod.example/".length());
        String id1029 = "spiffe://prod.example/" + repeat('c', 1_029 - "spiffe://prod.example/".length());

        for (String validId : new String[]{id257, id1028}) {
            String raw = "wss::discovery=c1:9093;discovery_tls_cert=/c.pem;discovery_tls_key=/k.pem;discovery_identity=" + validId + ";";
            DiscoveryConnectConfig d1 = DiscoveryConnectConfig.parse(raw);
            Assert.assertEquals(validId, d1.discoveryIdentity());
            DiscoveryConnectConfig d2 = DiscoveryConnectConfig.parseUnified(raw + "failover=on;");
            Assert.assertEquals(validId, d2.discoveryIdentity());
        }

        String over = "wss::discovery=c1:9093;discovery_tls_cert=/c.pem;discovery_tls_key=/k.pem;discovery_identity=" + id1029 + ";";
        try {
            DiscoveryConnectConfig.parse(over);
            Assert.fail("expected 1029-byte discovery_identity to fail");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.INVALID_IDENTITY, e.getErrorKind());
        }
        try {
            DiscoveryConnectConfig.parseUnified(over + "failover=on;");
            Assert.fail("expected 1029-byte discovery_identity to fail in unified mode");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.INVALID_IDENTITY, e.getErrorKind());
        }

        // D4 regression guard: valid IDNA2008 / UTS #46 punycode domains (deviation chars ß/ς/ZWNJ
        // and post-Unicode-3.2 scripts) accepted across parse, parseUnified, Sender, QwpQueryClient, QuestDB.
        String[] validPunycodeHosts = {
                "XN--BCHER-KVA.EXAMPLE:9093",
                "xn--strae-oqa.de:9093",
                "XN--STRAE-OQA.DE:9093",
                "xn--fuball-cta.de:9093",
                "xn--nxasmm1c.gr:9093",
                "xn--mgba3gch31f060k.ir:9093",
                "xn--test-z1b.example:9093",
                "xn--test-90e.example:9093",
                "xn--7idjb0f4ck.example:9093",
                "xn--e28h.example:9093"
        };
        for (String host : validPunycodeHosts) {
            String raw = "wss::discovery=" + host + ";";
            DiscoveryConnectConfig d1 = DiscoveryConnectConfig.parse(raw);
            Assert.assertEquals(host.toLowerCase(Locale.ROOT), d1.discoveryAddrs().get(0).toString());
            DiscoveryConnectConfig d2 = DiscoveryConnectConfig.parseUnified(raw + "failover=on;");
            Assert.assertEquals(d1, d2);
            Assert.assertNotNull(Sender.builder(raw));
            try (QwpQueryClient qc = QwpQueryClient.fromConfig(raw)) {
                Assert.assertNotNull(qc);
            }
            try (QuestDB db = QuestDB.builder().fromConfig(raw).senderPoolMin(0).queryPoolMin(0).build()) {
                Assert.assertNotNull(db);
            }
        }

        // M5 regression guard: valid single-label 0x-prefixed non-hex hostname accepted end-to-end.
        DiscoveryConnectConfig zeroXHost = DiscoveryConnectConfig.parse("wss::discovery=0xhost:9093;");
        Assert.assertEquals("0xhost:9093", zeroXHost.discoveryAddrs().get(0).toString());
        Assert.assertEquals(zeroXHost, DiscoveryConnectConfig.parseUnified("wss::discovery=0xhost:9093;failover=on;"));
        Assert.assertNotNull(Sender.builder("wss::discovery=0xhost:9093;"));

        // Invalid punycode & WHATWG 0x hex-only final labels rejected.
        for (String badHost : new String[]{
                "xn--zzzzzz:9093",
                "xn--:9093",
                "xn--abc.example:9093",
                "xn---a.example:9093",
                "0x7f000001:9093",
                "127.0.0.0x1:9093",
                "example.0x1:9093"
        }) {
            try {
                DiscoveryConnectConfig.parse("wss::discovery=" + badHost + ";");
                Assert.fail("expected bad host rejected: " + badHost);
            } catch (ManagedDiscoveryConfigException e) {
                Assert.assertEquals(badHost, ErrorKind.INVALID_ADDR, e.getErrorKind());
            }
        }

        // B1 regression guard: 31..=45-char mixed-case secrets (PATs, Base64 API keys) AND 46/64-char
        // lowercase keys pasted in key position NEVER leak into getDetailKey() or getMessage()!
        String pat40 = "ghp_A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8";
        String b64Key43 = "S0a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8s9T0u";
        String[] mixedSecrets = {pat40, b64Key43, "A" + repeat('b', 30), "A" + repeat('b', 44)};
        for (String secret : mixedSecrets) {
            for (String val : new String[]{"1", "", "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----"}) {
                try {
                    DiscoveryConnectConfig.parseUnified("wss::discovery=c1:9093;" + secret + "=" + val + ";");
                    Assert.fail("expected mixed-case secret key rejection for len=" + secret.length());
                } catch (ManagedDiscoveryConfigException e) {
                    Assert.assertEquals(ErrorKind.INVALID_SYNTAX, e.getErrorKind());
                    Assert.assertNull("detailKey must not leak mixed-case secret", e.getDetailKey());
                    Assert.assertFalse("message must not leak mixed-case secret", e.getMessage().contains(secret));
                    Assert.assertFalse("message must not leak PEM", e.getMessage().contains("-----BEGIN"));
                }
            }
        }

        // Exact 45-char unknown lowercase key IS shown; 46-char and 64-char ARE redacted (zero echo).
        String key45 = repeat('a', 45);
        try {
            DiscoveryConnectConfig.parseUnified("wss::discovery=c1:9093;" + key45 + "=1;");
            Assert.fail("expected 45-char unknown key rejection");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.UNKNOWN_KEY, e.getErrorKind());
            Assert.assertEquals(key45, e.getDetailKey());
        }
        for (int overLen : new int[]{46, 64}) {
            String secretKeyName = repeat('a', overLen);
            for (String val : new String[]{"1", "-----BEGIN PRIVATE KEY-----"}) {
                try {
                    DiscoveryConnectConfig.parseUnified("wss::discovery=c1:9093;" + secretKeyName + "=" + val + ";");
                    Assert.fail("expected overlong key rejection len=" + overLen);
                } catch (ManagedDiscoveryConfigException e) {
                    Assert.assertEquals(ErrorKind.UNKNOWN_KEY, e.getErrorKind());
                    Assert.assertNull("detailKey must be null for len=" + overLen, e.getDetailKey());
                    Assert.assertFalse("message must not echo len=" + overLen, e.getMessage().contains(secretKeyName));
                }
            }
        }

        // Cover all parseUnified structural error branches (EMPTY, MISSING_SCHEME, INVALID_SCHEME,
        // empty body, ConfigString.parse syntax error, missing required discovery=).
        assertParseUnifiedKind(null, ErrorKind.EMPTY);
        assertParseUnifiedKind("", ErrorKind.EMPTY);
        assertParseUnifiedKind("discovery=c1:9093;", ErrorKind.MISSING_SCHEME);
        assertParseUnifiedKind("WSS::discovery=c1:9093;", ErrorKind.INVALID_SCHEME);
        assertParseUnifiedKind("wss::", ErrorKind.INVALID_SYNTAX);
        assertParseUnifiedKind("wss::discovery", ErrorKind.INVALID_SYNTAX);
        assertParseUnifiedKind("wss::addr=db:9000;failover=on;", ErrorKind.MISSING_REQUIRED_KEY);
    }

    @Test
    public void testConfigStringUtf8ByteLengthMatchesStandardUtf8AndSaturatesWithoutOverflow() {
        String[] samples = {
                "",
                "ascii-only-123",
                "caf\u00e9",
                "\u4e2d\u6587",
                "emoji-\uD83D\uDE80-end",
                "unpaired-high-\uD800-tail",
                "unpaired-low-\uDC00-tail",
                "trailing-high-\uD800"
        };
        for (String s : samples) {
            Assert.assertEquals(
                    "UTF-8 byte length mismatch for: " + s,
                    s.getBytes(StandardCharsets.UTF_8).length,
                    ConfigString.utf8ByteLength(s)
            );
        }

        // A1 regression guard: repeating 3-byte BMP CharSequence exceeding Integer.MAX_VALUE bytes
        // saturates to Integer.MAX_VALUE instead of wrapping negative, and parse()/parseUnified()
        // short-circuit in O(1) via rawSeq.length() before touching charAt() or toString().
        final java.util.concurrent.atomic.AtomicInteger charAtCalls = new java.util.concurrent.atomic.AtomicInteger();
        CharSequence hugeBmp = new CharSequence() {
            private final int len = 715_827_883; // 715,827,883 * 3 = 2,147,483,649 > Integer.MAX_VALUE

            @Override
            public int length() {
                return len;
            }

            @Override
            public char charAt(int index) {
                charAtCalls.incrementAndGet();
                return '\u4e2d';
            }

            @Override
            public CharSequence subSequence(int start, int end) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String toString() {
                throw new AssertionError("parse()/parseUnified() must reject huge CharSequence before toString()");
            }
        };
        Assert.assertEquals(Integer.MAX_VALUE, ConfigString.utf8ByteLength(hugeBmp));
        charAtCalls.set(0);
        try {
            DiscoveryConnectConfig.parse(hugeBmp);
            Assert.fail("expected huge CharSequence rejected as TOO_LONG");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.TOO_LONG, e.getErrorKind());
        }
        try {
            DiscoveryConnectConfig.parseUnified(hugeBmp);
            Assert.fail("expected huge CharSequence rejected as TOO_LONG");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.TOO_LONG, e.getErrorKind());
        }
        Assert.assertEquals("parse/parseUnified must reject in O(1) without scanning charAt()", 0, charAtCalls.get());
    }

    @Test
    public void testQuestDbBuilderPoolBoundsDirectValidatePoolConfigRedactionAndSchemeRedaction() {
        // 1. Live QuestDB.builder().fromConfig(...).build() rejects pool min > max and lazy_connect
        //    conflicts BEFORE constructing SharedDiscoveryHub or touching the network.
        String[] badPoolConfigs = {
                "wss::discovery=coord-1.prod:9093;sender_pool_min=5;",
                "wss::discovery=coord-1.prod:9093;query_pool_min=5;",
                "wss::discovery=coord-1.prod:9093;sender_pool_min=3;sender_pool_max=2;",
                "wss::discovery=coord-1.prod:9093;query_pool_min=3;query_pool_max=2;",
                "wss::discovery=coord-1.prod:9093;housekeeper_interval_ms=99;",
                "wss::discovery=coord-1.prod:9093;lazy_connect=true;initial_connect_retry=sync;",
                "wss::discovery=coord-1.prod:9093;lazy_connect=true;query_pool_min=1;"
        };
        for (String cfg : badPoolConfigs) {
            try {
                QuestDB.builder().fromConfig(cfg).build().close();
                Assert.fail("QuestDB.builder().build() must reject: " + cfg);
            } catch (IllegalArgumentException expected) {
                Assert.assertNotNull(expected.getMessage());
            }
        }

        // 2. Direct QuestDBBuilder.validatePoolConfig redacts raw initial_connect_retry values so
        //    swallowed secrets never echo in IllegalArgumentException messages.
        String rawPoolSecret = "wss::discovery=coord-1.prod:9093;lazy_connect=true;initial_connect_retry=sync token=SECRET_DO_NOT_ECHO;";
        ConfigView secretPoolView = new ConfigView(ConfigString.parse(rawPoolSecret));
        try {
            QuestDBBuilder.validatePoolConfig(secretPoolView);
            Assert.fail("validatePoolConfig must reject lazy_connect with non-async initial_connect_retry");
        } catch (IllegalArgumentException expected) {
            Assert.assertNotNull(expected.getMessage());
            Assert.assertFalse("validatePoolConfig leaked secret: " + expected.getMessage(),
                    expected.getMessage().contains("SECRET_DO_NOT_ECHO"));
        }

        // 3. Direct DiscoveryConnectConfig.fromConfigView(cs, view, false) redacts invalid/mixed-case
        //    scheme values (e.g. pasted PAT in scheme position) from both detailKey and message.
        String secretScheme = "ghp_AbCdEfGhIjKlMnOpQrStUvWxYz012345";
        ConfigString badSchemeCs = ConfigString.parse(secretScheme + "::discovery=coord-1.prod:9093;");
        try {
            DiscoveryConnectConfig.fromConfigView(badSchemeCs, new ConfigView(badSchemeCs), false);
            Assert.fail("fromConfigView(tls=false) must reject invalid scheme");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ErrorKind.UNSUPPORTED_SCHEME, e.getErrorKind());
            Assert.assertNull("mixed-case scheme must not leak via detailKey", e.getDetailKey());
            Assert.assertFalse("mixed-case scheme must not leak via message: " + e.getMessage(),
                    e.getMessage().contains(secretScheme));
        }

        // 4. Direct Sender.builder rejects whitespace-only sf_dir and negative byte-size overflow.
        for (String badSender : new String[]{
                "wss::discovery=coord-1.prod:9093;sf_dir=   ;",
                "wss::discovery=coord-1.prod:9093;sf_max_segment_bytes=-9007199254740993k;"
        }) {
            try {
                Sender.builder(badSender);
                Assert.fail("Sender.builder must reject: " + badSender);
            } catch (LineSenderException expected) {
                Assert.assertNotNull(expected.getMessage());
            }
        }
    }

    private static void assertAllUnifiedEntryPointsFailWithKind(String raw, ErrorKind expected) {
        try {
            DiscoveryConnectConfig.parseUnified(raw);
            Assert.fail("parseUnified expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("parseUnified mismatch for " + raw, expected, e.getErrorKind());
        }
        ConfigString cs = ConfigString.parse(raw);
        try {
            DiscoveryConnectConfig.fromConfigView(cs, new ConfigView(cs), "wss".equals(cs.schema()));
            Assert.fail("fromConfigView expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("fromConfigView mismatch for " + raw, expected, e.getErrorKind());
        }
        try {
            Sender.builder(raw);
            Assert.fail("Sender.builder expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("Sender.builder mismatch for " + raw, expected, e.getErrorKind());
        }
        try {
            QwpQueryClient.fromConfig(raw).close();
            Assert.fail("QwpQueryClient.fromConfig expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("QwpQueryClient.fromConfig mismatch for " + raw, expected, e.getErrorKind());
        }
        try {
            QuestDB.builder().fromConfig(raw).senderPoolMin(0).queryPoolMin(0).build().close();
            Assert.fail("QuestDB.builder expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("QuestDB.builder mismatch for " + raw, expected, e.getErrorKind());
        }
    }

    private static void assertParseUnifiedKind(CharSequence raw, ErrorKind expected) {
        try {
            DiscoveryConnectConfig.parseUnified(raw);
            Assert.fail("expected " + expected + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(expected, e.getErrorKind());
        }
    }

    private static void assertQuestDbOrClientRejects(String id, String input) {
        try {
            ConfigString cs = ConfigString.parse(input);
            ConfigView view = new ConfigView(cs);
            boolean tls = "wss".equals(cs.schema());
            DiscoveryConnectConfig.fromConfigView(cs, view, tls);
            Sender.LineSenderBuilder.validateWsConfigSyntax(input);
            QwpQueryClient.validateConfigSyntax(cs, view, tls);
            QuestDBBuilder.validatePoolConfig(view);
            Assert.fail("expected Sender/QwpQueryClient/QuestDBBuilder/fromConfigView to reject unified error vector: " + id);
        } catch (IllegalArgumentException | LineSenderException expected) {
            assertNoSecretEcho(id, input, expected.getMessage());
        }
    }

    private static void assertDiscoveryOnlyError(
            String id,
            String input,
            String expectedCode,
            Map<String, Object> relocated
    ) {
        try {
            DiscoveryConnectConfig.parse(input);
            Assert.fail("expected discovery_only failure (" + expectedCode + ") for " + id);
        } catch (ManagedDiscoveryConfigException e) {
            ErrorKind expectedKind = mapContractErrorCode(expectedCode);
            Assert.assertEquals("discovery_only error kind mismatch for " + id + ": " + e.getMessage(), expectedKind, e.getErrorKind());
            if ("relocated_legacy_key".equals(expectedCode)) {
                String expectedHint = (String) relocated.get(e.getDetailKey());
                Assert.assertNotNull("relocated detailKey missing for " + id, expectedHint);
                Assert.assertTrue("relocated hint mismatch for " + id + ": " + e.getMessage(),
                        e.getMessage().contains(expectedHint));
            }
            assertNoSecretEcho(id, input, e.getMessage());
        }
    }

    private static void assertUnifiedError(
            String id,
            String input,
            String expectedCode,
            Map<String, Object> relocated
    ) {
        try {
            DiscoveryConnectConfig.parseUnified(input);
            Assert.fail("expected unified failure (" + expectedCode + ") for " + id);
        } catch (ManagedDiscoveryConfigException e) {
            ErrorKind expectedKind = mapContractErrorCode(expectedCode);
            Assert.assertEquals("unified error kind mismatch for " + id + ": " + e.getMessage(), expectedKind, e.getErrorKind());
            if ("relocated_legacy_key".equals(expectedCode)) {
                String expectedHint = (String) relocated.get(e.getDetailKey());
                Assert.assertNotNull("relocated detailKey missing for " + id, expectedHint);
                Assert.assertTrue("relocated hint mismatch for " + id + ": " + e.getMessage(),
                        e.getMessage().contains(expectedHint));
            }
            assertNoSecretEcho(id, input, e.getMessage());
        }
    }

    private static void assertNoSecretEcho(String id, String input, String msg) {
        if (msg == null) {
            return;
        }
        if (input.contains("SECRET_DO_NOT_ECHO")) {
            Assert.assertFalse("secret leaked for " + id, msg.contains("SECRET_DO_NOT_ECHO"));
        }
        if (input.contains("changeit")) {
            Assert.assertFalse("truststore password leaked for " + id, msg.contains("changeit"));
        }
        if (input.contains("-----BEGIN PRIVATE KEY-----")) {
            Assert.assertFalse("PEM leaked for " + id, msg.contains("-----BEGIN PRIVATE KEY-----"));
        }
    }

    private static int findUnusedLoopbackPort() throws IOException {
        try (ServerSocket ss = new ServerSocket(0)) {
            return ss.getLocalPort();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> loadContract() throws IOException {
        try (InputStream in = QwpConnectStringContractTest.class.getResourceAsStream(CONTRACT_RESOURCE)) {
            Assert.assertNotNull("missing contract resource: " + CONTRACT_RESOURCE, in);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            while ((n = in.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
            return StrictMc1Json.parseObject(out.toByteArray(), 256 * 1024);
        }
    }

    private static ErrorKind mapContractErrorCode(String code) {
        switch (code) {
            case "unsupported_scheme":
                return ErrorKind.UNSUPPORTED_SCHEME;
            case "conflicting_keys":
                return ErrorKind.CONFLICTING_KEYS;
            case "insecure_tls_forbidden":
                return ErrorKind.INSECURE_TLS_FORBIDDEN;
            case "duplicate_key":
                return ErrorKind.DUPLICATE_KEY;
            case "invalid_zone":
                return ErrorKind.INVALID_ZONE;
            case "strict_zone_policy_without_zone":
                return ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE;
            case "unpaired_mtls_key":
                return ErrorKind.UNPAIRED_MTLS_KEY;
            case "identity_without_mtls_cert":
                return ErrorKind.IDENTITY_WITHOUT_MTLS_CERT;
            case "inline_secret_forbidden":
                return ErrorKind.INLINE_SECRET_FORBIDDEN;
            case "invalid_path":
                return ErrorKind.INVALID_PATH;
            case "invalid_addr":
                return ErrorKind.INVALID_ADDR;
            case "control_character":
                return ErrorKind.CONTROL_CHARACTER;
            case "unknown_key":
            case "relocated_legacy_key":
                return ErrorKind.UNKNOWN_KEY;
            case "data_plane_key_not_allowed":
                return ErrorKind.DATA_PLANE_KEY_NOT_ALLOWED;
            case "swallowed_secret_option":
                return ErrorKind.SWALLOWED_SECRET_OPTION;
            case "invalid_data_plane_value":
                return ErrorKind.INVALID_DATA_PLANE_VALUE;
            case "missing_required_key":
                return ErrorKind.MISSING_REQUIRED_KEY;
            case "empty_value":
                return ErrorKind.EMPTY_VALUE;
            case "invalid_syntax":
                return ErrorKind.INVALID_SYNTAX;
            case "too_long":
                return ErrorKind.TOO_LONG;
            default:
                throw new AssertionError("unmapped contract error code: " + code);
        }
    }

    private static String repeat(char c, int count) {
        StringBuilder sb = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            sb.append(c);
        }
        return sb.toString();
    }

    private static long toLong(Object val) {
        return ((Number) val).longValue();
    }
}
