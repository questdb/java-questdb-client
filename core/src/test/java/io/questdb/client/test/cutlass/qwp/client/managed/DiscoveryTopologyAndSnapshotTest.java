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

import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Exhaustive unit tests for Wave-T discovery wire models ({@link DiscoveryServer},
 * {@link PrimaryProjection}, {@link DiscoverySnapshot}) and {@link DiscoveryConnectConfig}.
 */
public class DiscoveryTopologyAndSnapshotTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    private static final String NODE_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    private static final String NODE_C = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Test
    public void testDiscoveryConnectConfigMinimalOneWayAndFullMtls() {
        // Minimal ad-hoc one-way TLS (no client cert, no authority, no cluster, OS trust roots).
        DiscoveryConnectConfig minimal = DiscoveryConnectConfig.parse(
                "wss::discovery=coord-1.prod.internal:9093,coord-2.prod.internal:9093;"
        );
        Assert.assertEquals(2, minimal.discoveryAddrs().size());
        Assert.assertEquals("coord-1.prod.internal:9093", minimal.discoveryAddrs().get(0).toString());
        Assert.assertNull(minimal.discoveryCluster());
        Assert.assertNull(minimal.discoveryAuthority());
        Assert.assertNull(minimal.discoveryTlsRoots());
        Assert.assertNull(minimal.discoveryTlsCert());
        Assert.assertNull(minimal.discoveryTlsKey());
        Assert.assertNull(minimal.discoveryIdentity());
        Assert.assertNull(minimal.discoveryStaleAfterMs());
        Assert.assertEquals(30_000L, minimal.effectiveStaleAfterMs());
        Assert.assertNull(minimal.effectiveDiscoveryTlsRoots());
        Assert.assertNull(minimal.effectiveQwpTlsRoots());
        Assert.assertFalse(minimal.usesMtls());
        Assert.assertEquals("any", minimal.target());
        Assert.assertNull(minimal.zone());
        Assert.assertEquals("prefer", minimal.zonePolicy());

        // Single CA fallback: discovery_tls_roots -> effectiveQwpTlsRoots, tls_roots -> effectiveDiscoveryTlsRoots.
        DiscoveryConnectConfig discOnlyCa = DiscoveryConnectConfig.parse(
                "wss::discovery=c1:9093;discovery_tls_roots=/etc/qdb/ca.pem;"
        );
        Assert.assertEquals("/etc/qdb/ca.pem", discOnlyCa.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/qdb/ca.pem", discOnlyCa.effectiveQwpTlsRoots());

        DiscoveryConnectConfig qwpOnlyCa = DiscoveryConnectConfig.parse(
                "wss::discovery=c1:9093;tls_roots=/etc/qdb/qdb-ca.pem;"
        );
        Assert.assertEquals("/etc/qdb/qdb-ca.pem", qwpOnlyCa.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/qdb/qdb-ca.pem", qwpOnlyCa.effectiveQwpTlsRoots());

        // Full mTLS with separate CAs, IPv6, zone + zone_policy=strict, target=replica.
        DiscoveryConnectConfig full = DiscoveryConnectConfig.parse(
                "wss::discovery=[::1]:9093,127.0.0.1:9094,COORD-3.PROD:9095;"
                        + "discovery_cluster=prod;"
                        + "discovery_authority=" + AUTH_ID + ";"
                        + "discovery_tls_roots=/etc/qdb/disc;;ca.pem;"
                        + "discovery_tls_cert=/etc/qdb/client.pem;"
                        + "discovery_tls_key=/etc/qdb/client.key;"
                        + "discovery_identity=spiffe://prod/client;"
                        + "discovery_stale_after_ms=45000;"
                        + "tls_roots=/etc/qdb/qdb-ca.pem;"
                        + "tls_verify=on;"
                        + "target=replica;"
                        + "zone=eu-west-1a;"
                        + "zone_policy=strict;"
        );
        Assert.assertTrue(full.usesMtls());
        Assert.assertEquals("[::1]:9093", full.discoveryAddrs().get(0).toString());
        Assert.assertEquals("coord-3.prod:9095", full.discoveryAddrs().get(2).toString());
        Assert.assertEquals("/etc/qdb/disc;ca.pem", full.effectiveDiscoveryTlsRoots());
        Assert.assertEquals("/etc/qdb/qdb-ca.pem", full.effectiveQwpTlsRoots());
        Assert.assertEquals("spiffe://prod/client", full.discoveryIdentity());
        Assert.assertEquals(45_000L, full.effectiveStaleAfterMs());
        Assert.assertEquals("replica", full.target());
        Assert.assertEquals("eu-west-1a", full.zone());
        Assert.assertEquals("strict", full.zonePolicy());
    }

    @Test
    public void testDiscoveryConnectConfigRejections() {
        assertConfigError("ws::discovery=c1:9093;", ErrorKind.UNSUPPORTED_SCHEME);
        assertConfigError("https::discovery=c1:9093;", ErrorKind.UNSUPPORTED_SCHEME);
        assertConfigError("wss::discovery=c1:9093;addr=db:9000;", ErrorKind.CONFLICTING_KEYS);
        assertConfigError("wss::addr=db:9000;", ErrorKind.MISSING_REQUIRED_KEY);
        assertConfigError("wss::discovery=c1:9093;tls_verify=unsafe_off;", ErrorKind.INSECURE_TLS_FORBIDDEN);
        assertConfigError("wss::discovery=c1:9093;tls_verify=maybe;", ErrorKind.INVALID_TLS_VERIFY);
        assertConfigError("wss::discovery=c1:9093;discovery_tls_cert=/c.pem;", ErrorKind.UNPAIRED_MTLS_KEY);
        assertConfigError("wss::discovery=c1:9093;discovery_tls_key=/c.key;", ErrorKind.UNPAIRED_MTLS_KEY);
        assertConfigError("wss::discovery=c1:9093;discovery_identity=client.test;", ErrorKind.IDENTITY_WITHOUT_MTLS_CERT);
        assertConfigError("wss::discovery=c1:9093;zone_policy=strict;", ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE);
        assertConfigError("wss::discovery=c1:9093;zone_policy=bad;", ErrorKind.INVALID_ZONE_POLICY);
        assertConfigError("wss::discovery=c1:9093;target=invalid;", ErrorKind.INVALID_TARGET);
        assertConfigError("wss::discovery=c1:9093;zone=EU-WEST-1A;", ErrorKind.INVALID_ZONE);
        assertConfigError("wss::discovery=c1:9093;zone=-bad;", ErrorKind.INVALID_ZONE);
        assertConfigError("wss::discovery=c1:9093,c1:9093;", ErrorKind.DUPLICATE_ADDR);
        assertConfigError("wss::discovery=C1:9093,c1:9093;", ErrorKind.DUPLICATE_ADDR);
        assertConfigError("wss::discovery=[0:0:0:0:0:0:0:1]:9093,[::1]:9093;", ErrorKind.DUPLICATE_ADDR);
        assertConfigError("wss::discovery=c1:9093;discovery=c2:9093;", ErrorKind.DUPLICATE_KEY);
        assertConfigError("wss::discovery=c1:9093;discovery_stale_after_ms=0;", ErrorKind.INVALID_STALE_AFTER_MS);
        assertConfigError("wss::discovery=c1:9093;discovery_stale_after_ms=01;", ErrorKind.INVALID_STALE_AFTER_MS);
        assertConfigError("wss::discovery=c1:9093;discovery_stale_after_ms=3600001;", ErrorKind.INVALID_STALE_AFTER_MS);
        assertConfigError("wss::discovery=c1:9093;discovery_tls_roots=-----BEGIN CERTIFICATE-----;", ErrorKind.INLINE_SECRET_FORBIDDEN);
        assertConfigError("wss::discovery=c1:9093;unknown_key=foo;", ErrorKind.UNKNOWN_KEY);
    }

    @Test
    public void testDiscoveryServerValidationAndJsonRoundTrip() {
        DiscoveryServer srv = new DiscoveryServer(
                NODE_A, 2L, 4L, DiscoveryServerRole.PRIMARY,
                "wss://qdb-1.az-a.internal:9000", "qdb-1.az-a.internal", "eu-west-1a", true
        );
        Assert.assertEquals("qdb-1.az-a.internal", srv.parsedHost());
        Assert.assertEquals(9000, srv.parsedPort());
        Assert.assertEquals("/read/v1", srv.parsedReadPath());

        String canonical = StrictMc1Json.encodeCanonical(srv.toJsonMap());
        Map<String, Object> parsed = StrictMc1Json.parseObject(
                canonical.getBytes(StandardCharsets.UTF_8), ManagedDiscoveryClient.MAX_DISCOVERY_REPLY_BYTES);
        DiscoveryServer decoded = DiscoveryServer.fromJsonMap(parsed);
        Assert.assertEquals(srv, decoded);

        // IPv6 + custom path + null zone.
        DiscoveryServer ipv6 = new DiscoveryServer(
                NODE_B, 1L, 1L, DiscoveryServerRole.REPLICA,
                "https://[::1]:9443/custom/read", "::1", null, false
        );
        Assert.assertEquals("::1", ipv6.parsedHost());
        Assert.assertEquals(9443, ipv6.parsedPort());
        Assert.assertEquals("/custom/read", ipv6.parsedReadPath());
        Assert.assertNull(ipv6.zone());
        Assert.assertFalse(ipv6.readReady());

        // Reject malformed origins, roles, zones, zero counters, and extra fields.
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 0L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 0L, DiscoveryServerRole.REPLICA, "wss://h:9000", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "ws://h:9000", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://user@h:9000", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000?k=v", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000#frag", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h\\x:9000", "h", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000", "bad san", null, true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000", "h", "UPPER-ZONE", true));
        assertProtocolError(() -> new DiscoveryServer(NODE_A, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://h:9000", "h", "-bad", true));
        assertProtocolError(() -> DiscoveryServerRole.fromWireValue("standby"));

        Map<String, Object> extraKey = new LinkedHashMap<>(srv.toJsonMap());
        extraKey.put("unexpected", "x");
        assertProtocolError(() -> DiscoveryServer.fromJsonMap(extraKey));
    }

    @Test
    public void testDiscoverySnapshotInvariantsAndCanonicalShuffleEquivalence() {
        ManagedBinding bindingA = makeBinding(NODE_A, 2L, 4L, "wss://qdb-a.test:9000", "qdb-a.test");
        DiscoveryServer primaryA = new DiscoveryServer(
                NODE_A, 2L, 4L, DiscoveryServerRole.PRIMARY, "wss://qdb-a.test:9000", "qdb-a.test", "eu-west-1a", true);
        DiscoveryServer replicaB = new DiscoveryServer(
                NODE_B, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://qdb-b.test:9000", "qdb-b.test", "eu-west-1a", true);
        DiscoveryServer replicaC = new DiscoveryServer(
                NODE_C, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://qdb-c.test:9000", "qdb-c.test", "eu-west-1b", true);

        DiscoverySnapshot snap1 = new DiscoverySnapshot(
                PrimaryProjection.active(bindingA), Arrays.asList(primaryA, replicaB, replicaC));
        DiscoverySnapshot snap2Shuffled = new DiscoverySnapshot(
                PrimaryProjection.active(bindingA), Arrays.asList(primaryA, replicaC, replicaB));

        // Wire order is preserved for read load balancing...
        Assert.assertNotEquals(snap1, snap2Shuffled);
        // ...while canonical topology equivalence is invariant to replica shuffle order!
        Assert.assertTrue(snap1.sameCanonicalTopology(snap2Shuffled));
        Assert.assertTrue(snap2Shuffled.sameCanonicalTopology(snap1));

        // JSON round-trip.
        String json = StrictMc1Json.encodeCanonical(snap1.toJsonMap());
        Map<String, Object> parsed = StrictMc1Json.parseObject(
                json.getBytes(StandardCharsets.UTF_8), ManagedDiscoveryClient.MAX_DISCOVERY_REPLY_BYTES);
        Assert.assertEquals(snap1, DiscoverySnapshot.fromJsonMap(parsed));

        // Missing primary entry when active -> rejected.
        assertProtocolError(() -> new DiscoverySnapshot(
                PrimaryProjection.active(bindingA), Collections.singletonList(replicaB)));

        // Mismatched primary entry when active -> rejected.
        DiscoveryServer wrongGenPrimary = new DiscoveryServer(
                NODE_A, 99L, 4L, DiscoveryServerRole.PRIMARY, "wss://qdb-a.test:9000", "qdb-a.test", "eu-west-1a", true);
        assertProtocolError(() -> new DiscoverySnapshot(
                PrimaryProjection.active(bindingA), Collections.singletonList(wrongGenPrimary)));

        // Multiple primary entries -> rejected.
        DiscoveryServer secondPrimary = new DiscoveryServer(
                NODE_B, 1L, 1L, DiscoveryServerRole.PRIMARY, "wss://qdb-b.test:9000", "qdb-b.test", "eu-west-1a", true);
        assertProtocolError(() -> new DiscoverySnapshot(
                PrimaryProjection.active(bindingA), Arrays.asList(primaryA, secondPrimary)));

        // Primary entry present when no_active -> rejected.
        assertProtocolError(() -> new DiscoverySnapshot(
                PrimaryProjection.noActive("failover_in_progress"), Collections.singletonList(primaryA)));

        // Replicas present when no_active -> ALLOWED (reads continue during primary failover!).
        DiscoverySnapshot failoverSnap = DiscoverySnapshot.noActive(
                "failover_in_progress", Arrays.asList(replicaB, replicaC));
        Assert.assertEquals(2, failoverSnap.servers().size());
        Assert.assertNull(failoverSnap.activeBinding());

        // Duplicate node_id -> rejected.
        assertProtocolError(() -> new DiscoverySnapshot(
                PrimaryProjection.noActive("none"), Arrays.asList(replicaB, replicaB)));

        // Exceeding MAX_DISCOVERY_SERVERS (128) -> rejected.
        List<DiscoveryServer> tooMany = new ArrayList<>(129);
        for (int i = 0; i < 129; i++) {
            String uuid = String.format(Locale.ROOT, "00000000-0000-4000-8000-%012d", i + 1);
            tooMany.add(new DiscoveryServer(
                    uuid, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://r" + i + ".test:9000", "r" + i + ".test", "az-a", true));
        }
        assertProtocolError(() -> new DiscoverySnapshot(PrimaryProjection.noActive("none"), tooMany));
    }

    @Test
    public void testDiscoverySnapshot64512ByteCapAndDirectCanonicalLengthParity() {
        // 1. Verify computeCanonicalJsonUtf8Length matches StrictMc1Json.encodeCanonicalBytes byte-for-byte
        //    across ACTIVE, NO_ACTIVE, BINDING_REFUSED, null/non-null zones, readReady true/false,
        //    escaped characters, and max unsigned 64-bit counters.
        ManagedBinding binding = makeBinding(NODE_A, Long.parseUnsignedLong("18446744073709551615"), 42L,
                "wss://qdb-a.internal:9443/write/v4", "qdb-a.internal");
        DiscoveryServer p = new DiscoveryServer(
                NODE_A, Long.parseUnsignedLong("18446744073709551615"), 42L,
                DiscoveryServerRole.PRIMARY, "wss://qdb-a.internal:9443/write/v4", "qdb-a.internal", "eu-west-1a", true);
        DiscoveryServer rNullZone = new DiscoveryServer(
                NODE_B, Long.parseUnsignedLong("10000000000000000000"), Long.parseUnsignedLong("9999999999999999999"),
                DiscoveryServerRole.REPLICA, "wss://qdb-b.internal:9443/read/v1", "qdb-b.internal", null, false);
        DiscoveryServer rEscaped = new DiscoveryServer(
                NODE_C, 1L, 1L,
                DiscoveryServerRole.REPLICA, "wss://qdb-c.internal:9443/read/v1", "qdb-c.internal", "az-1_b.0", true);

        DiscoverySnapshot[] samples = new DiscoverySnapshot[]{
                new DiscoverySnapshot(PrimaryProjection.active(binding), Arrays.asList(p, rNullZone, rEscaped)),
                DiscoverySnapshot.noActive("failover_in_progress", Arrays.asList(rNullZone, rEscaped)),
                DiscoverySnapshot.noActive("none"),
                DiscoverySnapshot.bindingRefused("storage_conflict")
        };
        for (int i = 0; i < samples.length; i++) {
            DiscoverySnapshot sample = samples[i];
            int expectedBytes = StrictMc1Json.encodeCanonicalBytes(sample.toJsonMap()).length;
            int computedBytes = DiscoverySnapshot.computeCanonicalJsonUtf8Length(sample.primary(), sample.servers());
            Assert.assertEquals("sample " + i, expectedBytes, computedBytes);
            // Round-trip fromJsonMap accepts snapshots well under 64,512 bytes.
            DiscoverySnapshot parsed = DiscoverySnapshot.fromJsonMap(sample.toJsonMap());
            Assert.assertTrue(sample.sameCanonicalTopology(parsed));
        }

        // 2. Construct <= 128 servers (32 servers) whose canonical JSON exceeds MAX_DISCOVERY_TOPOLOGY_JSON_BYTES (64,512).
        StringBuilder pathPad = new StringBuilder(1_900);
        pathPad.append('/');
        for (int i = 0; i < 1_899; i++) {
            pathPad.append('a');
        }
        List<DiscoveryServer> oversized = new ArrayList<>(32);
        for (int i = 0; i < 32; i++) {
            String uuid = String.format(Locale.ROOT, "00000000-0000-4000-8000-%012d", i + 1);
            oversized.add(new DiscoveryServer(
                    uuid, 1L, 1L, DiscoveryServerRole.REPLICA,
                    "wss://r" + i + ".internal:9000" + pathPad,
                    "r" + i + ".internal",
                    "eu-west-1a",
                    true
            ));
        }
        DiscoverySnapshot overSnap = DiscoverySnapshot.noActive("none", oversized);
        int exactBytes = StrictMc1Json.encodeCanonicalBytes(overSnap.toJsonMap()).length;
        Assert.assertTrue("expected > 64512 bytes, got " + exactBytes,
                exactBytes > io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.MAX_DISCOVERY_TOPOLOGY_JSON_BYTES);
        Assert.assertEquals(exactBytes,
                DiscoverySnapshot.computeCanonicalJsonUtf8Length(overSnap.primary(), overSnap.servers()));
        try {
            DiscoverySnapshot.fromJsonMap(overSnap.toJsonMap());
            Assert.fail("expected MESSAGE_TOO_LARGE when canonical JSON exceeds 64,512 bytes");
        } catch (ManagedProtocolException expected) {
            Assert.assertEquals(ManagedProtocolException.Kind.MESSAGE_TOO_LARGE, expected.getKind());
            Assert.assertTrue(expected.getMessage().contains("64512"));
        }
    }

    private static void assertConfigError(String raw, ErrorKind expectedKind) {
        try {
            DiscoveryConnectConfig.parse(raw);
            Assert.fail("expected " + expectedKind + " for: " + raw);
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("for " + raw + " got: " + e.getMessage(), expectedKind, e.getErrorKind());
        }
    }

    private static void assertProtocolError(Runnable action) {
        try {
            action.run();
            Assert.fail("expected ManagedProtocolException");
        } catch (ManagedProtocolException expected) {
            // expected
        }
    }

    private static ManagedBinding makeBinding(
            String nodeId,
            long generation,
            long endpointRev,
            String origin,
            String tlsIdentity
    ) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", STORAGE_NS),
                DB_ID,
                new ManagedIntentRef("op-1", DIGEST),
                1L,
                new ManagedGrantRef("op-1", 1L, new ManagedIncarnation(nodeId, generation)),
                endpointRev,
                origin,
                tlsIdentity
        );
    }
}
