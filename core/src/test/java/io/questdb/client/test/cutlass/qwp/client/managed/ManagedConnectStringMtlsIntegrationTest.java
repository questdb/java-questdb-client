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
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchHandle;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchListener;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchProjection;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Live TLS 1.3 mTLS integration tests verifying the R2-CLIENT symmetric {@code wss::} connect
 * string and single-SAN automatic {@code X-QuestDB-Identity} end-to-end with Q1 Part B safety
 * invariants preserved:
 * <ul>
 *   <li>{@link ManagedDiscoveryClient#fromConfig(CharSequence)} with omitted {@code identity}
 *       performs live TLS 1.3 mTLS {@code lookupFresh} and {@code watch}, marks diagnostic
 *       staleness after {@code stale_after_ms} despite WS Ping/Pong frames, discards view on
 *       {@code ResnapshotRequired}, and enforces live revocation.</li>
 *   <li>{@link Sender#fromConfig(CharSequence)} and {@link Sender#builder(CharSequence)}
 *       configured solely via the symmetric {@code wss::} connect string perform fresh lookup,
 *       keep existing live QWP sockets open during coordinator quorum loss via
 *       {@code STATUS_DURABLE_ACK} backpressure, never fall back to cached routes on reconnect
 *       during quorum loss, fail over cleanly to a new primary, cancel stale in-flight connects
 *       on watch withdrawal, and refuse silent legacy downgrade and {@code endpoint_reuse}
 *       before sending any application bytes.</li>
 * </ul>
 */
public class ManagedConnectStringMtlsIntegrationTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    private static final String NODE_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testManagedDiscoveryFromConfigLookupWatchStalenessPingPongAndRevocation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-mtls").toPath();
            CertAndKey ca = ManagedTestPki.createCa("managed-disc-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord-1", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            String spiffeSan = "spiffe://prod.cluster/ns/qwp/sa/sender-a";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(
                    ca, "sender-a", null, new String[]{spiffeSan}, null);

            Path caPath = ca.writeCert(dir, "ca.pem");
            Path clientCertPath = clientCert.writeCert(dir, "client.pem");
            Path clientKeyPath = clientCert.writeKey(dir, "client.key");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, spiffeSan)) {
                ManagedBinding b1 = bindingFor(1L, 1L, NODE_A, 1L, 1L, "wss://127.0.0.1:19443/write/v4", "qdb-a.managed.test");
                ManagedCursor c1 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
                c5.setState(c1, LookupResult.active(b1, c1));

                // Identity omitted -> auto-extracted from single SPIFFE URI SAN.
                String wssConnect = "wss::addr=127.0.0.1:" + c5.getPort()
                        + ";cluster=prod;authority=" + AUTH_ID
                        + ";tls_roots=" + caPath
                        + ";tls_cert=" + clientCertPath
                        + ";tls_key=" + clientKeyPath
                        + ";stale_after_ms=300;";

                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(wssConnect)) {
                    Assert.assertEquals(spiffeSan, client.resolvedIdentity());

                    // 1. Fresh lookup succeeds and server observed auto-extracted identity.
                    LookupResult res1 = client.lookupFresh(3_000L);
                    Assert.assertTrue("expected Active, got " + res1, res1.isActive());
                    Assert.assertEquals(b1, res1.binding());
                    Assert.assertEquals(spiffeSan, c5.lastObservedIdentity());

                    // 2. Quorum loss -> lookupFresh returns Unavailable (zero cached-route fallback!).
                    c5.setQuorumUnavailable(true);
                    LookupResult duringLoss = client.lookupFresh(2_000L);
                    Assert.assertTrue("lookupFresh MUST return Unavailable on quorum loss, got " + duringLoss,
                            duringLoss.isUnavailable());
                    c5.setQuorumUnavailable(false);

                    // 3. Watch: snapshot -> Ping/Pong does NOT reset staleness -> live event -> resnapshot.
                    BlockingQueue<WatchProjection> projections = new LinkedBlockingQueue<>();
                    BlockingQueue<String> resnapshots = new LinkedBlockingQueue<>();
                    CountDownLatch staleLatch = new CountDownLatch(1);
                    AtomicLong observedSilence = new AtomicLong(-1L);

                    try (WatchHandle watch = client.watch(null, new WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, WatchProjection projection) {
                            projections.offer(projection);
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                            resnapshots.offer(reason);
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                            observedSilence.set(silenceMillis);
                            staleLatch.countDown();
                        }
                    })) {
                        WatchProjection snap = projections.poll(3, TimeUnit.SECONDS);
                        Assert.assertNotNull(snap);
                        Assert.assertEquals(WatchProjection.Kind.ACTIVE, snap.kind());
                        Assert.assertEquals(b1, snap.binding());

                        // Send periodic WS Pings every 70ms for 450ms -> silence MUST still exceed 300ms!
                        for (int i = 0; i < 6; i++) {
                            Thread.sleep(70L);
                            c5.sendPingToAllWatches(("hb-" + i).getBytes(StandardCharsets.US_ASCII));
                        }
                        Assert.assertTrue("WS Ping/Pong MUST NOT prevent stale_after_ms diagnostic staleness",
                                staleLatch.await(2, TimeUnit.SECONDS));
                        Assert.assertTrue(observedSilence.get() >= 300L);
                        Assert.assertTrue(watch.isViewStale());

                        // Push new committed discovery event -> delivered & refreshes staleness!
                        ManagedBinding b2 = bindingFor(2L, 2L, NODE_B, 1L, 2L, "wss://127.0.0.1:19444/write/v4", "qdb-b.managed.test");
                        ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 20L);
                        c5.setState(c2, LookupResult.active(b2, c2));

                        WatchProjection ev = projections.poll(3, TimeUnit.SECONDS);
                        Assert.assertNotNull(ev);
                        Assert.assertEquals(WatchProjection.Kind.ACTIVE, ev.kind());
                        Assert.assertEquals(b2, ev.binding());

                        // Explicit ResnapshotRequired triggers listener callback.
                        c5.sendResnapshotToAllWatches("watch_lagged");
                        String reason = resnapshots.poll(3, TimeUnit.SECONDS);
                        Assert.assertEquals("watch_lagged", reason);
                    }

                    // 4. Live revocation closes active watch & refuses subsequent lookupFresh.
                    CountDownLatch watch2Attached = new CountDownLatch(1);
                    BlockingQueue<String> revResnapshots = new LinkedBlockingQueue<>();
                    try (WatchHandle watch2 = client.watch(null, new WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, WatchProjection projection) {
                            watch2Attached.countDown();
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                            revResnapshots.offer(reason);
                        }
                    })) {
                        Assert.assertTrue("watch2 must receive initial snapshot before revocation",
                                watch2Attached.await(3, TimeUnit.SECONDS));
                        c5.revokeIdentity(spiffeSan);
                        Assert.assertNotNull("revocation must close active watch promptly",
                                revResnapshots.poll(3, TimeUnit.SECONDS));
                    }
                    LookupResult afterRevoke = client.lookupFresh(2_000L);
                    Assert.assertTrue("revoked client must be Refused, got " + afterRevoke,
                            afterRevoke.isRefused());
                }
            }
        });
    }

    @Test
    public void testSenderFromConfigConnectsFailoverAndSurvivesQuorumLossViaDurableAckBackpressure() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("sender-e2e").toPath();
            CertAndKey ca = ManagedTestPki.createCa("managed-e2e-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpACert = ManagedTestPki.issueLeaf(ca, "qdb-a", new String[]{"qdb-a.managed.test"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpBCert = ManagedTestPki.issueLeaf(ca, "qdb-b", new String[]{"qdb-b.managed.test"}, null, new String[]{"127.0.0.1"});
            String clientSan = "qwp-sender-1.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender-1", new String[]{clientSan}, null, null);

            Path caPath = ca.writeCert(dir, "ca.pem");
            Path clientCertPath = clientCert.writeCert(dir, "client.pem");
            Path clientKeyPath = clientCert.writeKey(dir, "client.key");
            String table = "trades";

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, clientSan);
                 TestManagedQwpServer primaryA = new TestManagedQwpServer(qwpACert, table);
                 TestManagedQwpServer primaryB = new TestManagedQwpServer(qwpBCert, table)) {

                ManagedBinding bindingA = bindingFor(
                        1L, 1L, NODE_A, 1L, 1L,
                        "wss://127.0.0.1:" + primaryA.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                primaryA.setExpectedBinding(bindingA.base64UrlBinding());
                ManagedCursor c1 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
                c5.setState(c1, LookupResult.active(bindingA, c1));

                ManagedBinding bindingB = bindingFor(
                        2L, 2L, NODE_B, 1L, 2L,
                        "wss://127.0.0.1:" + primaryB.getPort() + "/write/v4",
                        "qdb-b.managed.test"
                );
                primaryB.setExpectedBinding(bindingB.base64UrlBinding());

                // Configured SOLELY via symmetric wss:: connect string (identity omitted -> auto-extracted!).
                String wssConnect = "wss::addr=127.0.0.1:" + c5.getPort()
                        + ";cluster=prod;authority=" + AUTH_ID
                        + ";tls_roots=" + caPath
                        + ";tls_cert=" + clientCertPath
                        + ";tls_key=" + clientKeyPath
                        + ";stale_after_ms=500;";

                try (Sender sender = Sender.builder(wssConnect)
                        .reconnectInitialBackoffMillis(50)
                        .reconnectMaxBackoffMillis(200)
                        .durableAckKeepaliveIntervalMillis(50)
                        .closeFlushTimeoutMillis(5_000)
                        .build()) {

                    QwpWebSocketSender qwp = (QwpWebSocketSender) sender;
                    Assert.assertTrue(qwp.getManagedDiscoveryClient() instanceof CoordinatorDiscoveryClient);
                    Assert.assertEquals(clientSan,
                            ((CoordinatorDiscoveryClient) qwp.getManagedDiscoveryClient()).resolvedIdentity());
                    Assert.assertEquals(1, primaryA.handshakesAccepted());
                    Assert.assertEquals(bindingA.base64UrlBinding(), primaryA.lastReceivedBinding());

                    // 1. Healthy batch 1: ordinary STATUS_OK does NOT advance ackedFsn; STATUS_DURABLE_ACK does.
                    primaryA.setHoldDurableAcks(true);
                    sender.table(table).longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                    long fsn1 = sender.flushAndGetSequence();
                    Assert.assertFalse("ordinary STATUS_OK must not advance durable ackedFsn",
                            sender.awaitAckedFsn(fsn1, 250L));
                    primaryA.setHoldDurableAcks(false);
                    Assert.assertTrue("STATUS_DURABLE_ACK must advance ackedFsn",
                            sender.awaitAckedFsn(fsn1, 3_000L));

                    // 2. Coordinator quorum loss while socket to Primary A is LIVE (`quorum_lost_live`):
                    //    Existing live socket stays open, governed by STATUS_DURABLE_ACK backpressure.
                    primaryA.setHoldDurableAcks(true);
                    c5.setQuorumUnavailable(true);
                    Thread.sleep(150L);
                    Assert.assertEquals("live socket must stay open during coordinator quorum loss",
                            1, primaryA.liveConnectionCount());
                    Assert.assertEquals(0L, qwp.getTotalReconnectAttempts());

                    sender.table(table).longColumn("v", 2).at(2_000_000L, ChronoUnit.MICROS);
                    long fsn2 = sender.flushAndGetSequence();
                    Assert.assertFalse("durable ACK held during quorum loss",
                            sender.awaitAckedFsn(fsn2, 250L));
                    Assert.assertEquals("live socket still open without reconnecting",
                            1, primaryA.liveConnectionCount());

                    c5.setQuorumUnavailable(false);
                    primaryA.setHoldDurableAcks(false);
                    Assert.assertTrue("durable ACK resumes on live socket after quorum recovery",
                            sender.awaitAckedFsn(fsn2, 3_000L));
                    Assert.assertEquals(1, primaryA.handshakesAccepted());

                    // 3. Socket drops during quorum loss (`quorum_lost_reconnect`):
                    //    Sender MUST call lookupFresh (Unavailable) and NEVER fall back to cached Primary A.
                    int primaryAHandshakesBeforeOutage = primaryA.handshakesSeen();
                    int lookupsBeforeOutage = c5.lookupCount();
                    c5.setQuorumUnavailable(true);
                    primaryA.setHoldDurableAcks(true);
                    sender.table(table).longColumn("v", 3).at(3_000_000L, ChronoUnit.MICROS);
                    long fsn3 = sender.flushAndGetSequence();
                    primaryA.disconnectAllClients();

                    long lookupDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (c5.lookupCount() < lookupsBeforeOutage + 2 && System.nanoTime() < lookupDeadlineNanos) {
                        Thread.sleep(20L);
                    }
                    Assert.assertTrue("reconnect must call lookupFresh repeatedly during outage",
                            c5.lookupCount() >= lookupsBeforeOutage + 2);
                    Assert.assertEquals("sender MUST NOT fall back to cached Primary A during quorum loss",
                            primaryAHandshakesBeforeOutage, primaryA.handshakesSeen());

                    // 4. Failover handover: publish Primary B before clearing quorum loss -> fresh lookup + replay fsn3!
                    ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 20L);
                    c5.setState(c2, LookupResult.active(bindingB, c2));
                    c5.setQuorumUnavailable(false);

                    Assert.assertTrue("un-ACKed batch must replay and reach durable ACK on Primary B",
                            sender.awaitAckedFsn(fsn3, 5_000L));
                    Assert.assertEquals("sender MUST NOT have reconnected to Primary A during handover",
                            primaryAHandshakesBeforeOutage, primaryA.handshakesSeen());
                    Assert.assertTrue(primaryB.handshakesAccepted() >= 1);
                    Assert.assertEquals(bindingB.base64UrlBinding(), primaryB.lastReceivedBinding());
                    Assert.assertTrue(primaryB.binaryFramesReceived() >= 1);

                    sender.table(table).longColumn("v", 4).at(4_000_000L, ChronoUnit.MICROS);
                    long fsn4 = sender.flushAndGetSequence();
                    Assert.assertTrue(sender.awaitAckedFsn(fsn4, 3_000L));
                }
            }
        });
    }

    @Test
    public void testSenderFromConfigSingleCallWorksEndToEnd() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("sender-from-config").toPath();
            CertAndKey ca = ManagedTestPki.createCa("simple-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpCert = ManagedTestPki.issueLeaf(ca, "qdb-a", new String[]{"qdb-a.managed.test"}, null, new String[]{"127.0.0.1"});
            String clientSan = "qwp-direct.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender", new String[]{clientSan}, null, null);

            Path caPath = ca.writeCert(dir, "ca.pem");
            Path certPath = clientCert.writeCert(dir, "client.pem");
            Path keyPath = clientCert.writeKey(dir, "client.key");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, clientSan);
                 TestManagedQwpServer primary = new TestManagedQwpServer(qwpCert, "metrics")) {

                ManagedBinding binding = bindingFor(
                        1L, 1L, NODE_A, 1L, 1L,
                        "wss://127.0.0.1:" + primary.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                primary.setExpectedBinding(binding.base64UrlBinding());
                ManagedCursor c1 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 5L);
                c5.setState(c1, LookupResult.active(binding, c1));

                String wssConnect = "wss::addr=127.0.0.1:" + c5.getPort()
                        + ";cluster=prod;authority=" + AUTH_ID
                        + ";tls_roots=" + caPath
                        + ";tls_cert=" + certPath
                        + ";tls_key=" + keyPath + ";";

                try (Sender sender = Sender.fromConfig(wssConnect)) {
                    sender.table("metrics").longColumn("val", 42).at(1_000_000L, ChronoUnit.MICROS);
                    long fsn = sender.flushAndGetSequence();
                    Assert.assertTrue(sender.awaitAckedFsn(fsn, 3_000L));
                }
                Assert.assertEquals(1, primary.binaryFramesReceived());
            }
        });
    }

    @Test
    public void testSilentDowngradeAndEndpointReuseRefusedBeforeAnyApplicationBytes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("handshake-refuse").toPath();
            CertAndKey ca = ManagedTestPki.createCa("refuse-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpCert = ManagedTestPki.issueLeaf(ca, "qdb-a", new String[]{"qdb-a.managed.test"}, null, new String[]{"127.0.0.1"});
            String clientSan = "qwp-sender-refuse.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender", new String[]{clientSan}, null, null);

            Path caPath = ca.writeCert(dir, "ca.pem");
            Path certPath = clientCert.writeCert(dir, "client.pem");
            Path keyPath = clientCert.writeKey(dir, "client.key");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, clientSan);
                 TestManagedQwpServer legacyServer = new TestManagedQwpServer(qwpCert, "t");
                 TestManagedQwpServer reusedServer = new TestManagedQwpServer(qwpCert, "t")) {

                // Case A: Legacy server omits X-QWP-Managed-* headers on 101 -> refused BEFORE any QWP data frame!
                legacyServer.setOmitManagedHeaders(true);
                ManagedBinding bindingLegacy = bindingFor(
                        1L, 1L, NODE_A, 1L, 1L,
                        "wss://127.0.0.1:" + legacyServer.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                ManagedCursor c1 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
                c5.setState(c1, LookupResult.active(bindingLegacy, c1));

                String wssConnect = "wss::addr=127.0.0.1:" + c5.getPort()
                        + ";cluster=prod;authority=" + AUTH_ID
                        + ";tls_roots=" + caPath
                        + ";tls_cert=" + certPath
                        + ";tls_key=" + keyPath + ";";

                try {
                    Sender.fromConfig(wssConnect).close();
                    Assert.fail("silent legacy downgrade MUST be refused");
                } catch (RuntimeException expected) {
                    assertHandshakeRefusedCode(expected, "unsupported_format");
                }
                Assert.assertTrue("upgrade must actually have been attempted on wire",
                        legacyServer.handshakesSeen() >= 1);
                Assert.assertEquals("zero application bytes may be sent after silent downgrade",
                        0, legacyServer.binaryFramesReceived());

                // Case B: Reused endpoint echoes a different binding (stale incarnation) -> refused BEFORE any app bytes!
                ManagedBinding bindingCurrent = bindingFor(
                        2L, 2L, NODE_A, 2L, 2L,
                        "wss://127.0.0.1:" + reusedServer.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                ManagedBinding bindingStale = bindingFor(
                        1L, 1L, NODE_A, 1L, 1L,
                        "wss://127.0.0.1:" + reusedServer.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                reusedServer.setOverrideEchoBinding(bindingStale.base64UrlBinding());
                ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 11L);
                c5.setState(c2, LookupResult.active(bindingCurrent, c2));

                try {
                    Sender.fromConfig(wssConnect).close();
                    Assert.fail("endpoint_reuse binding mismatch MUST be refused");
                } catch (RuntimeException expected) {
                    assertHandshakeRefusedCode(expected, "stale_incarnation");
                }
                Assert.assertTrue("upgrade must actually have been attempted on wire",
                        reusedServer.handshakesSeen() >= 1);
                Assert.assertEquals("zero application bytes may be sent on endpoint_reuse mismatch",
                        0, reusedServer.binaryFramesReceived());
            }
        });
    }

    @Test
    public void testStaleInFlightConnectCancelledByWatchWithdrawal() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("cancel-inflight").toPath();
            CertAndKey ca = ManagedTestPki.createCa("cancel-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpACert = ManagedTestPki.issueLeaf(ca, "qdb-a", new String[]{"qdb-a.managed.test"}, null, new String[]{"127.0.0.1"});
            CertAndKey qwpBCert = ManagedTestPki.issueLeaf(ca, "qdb-b", new String[]{"qdb-b.managed.test"}, null, new String[]{"127.0.0.1"});
            String clientSan = "qwp-cancel.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender", new String[]{clientSan}, null, null);

            Path caPath = ca.writeCert(dir, "ca.pem");
            Path certPath = clientCert.writeCert(dir, "client.pem");
            Path keyPath = clientCert.writeKey(dir, "client.key");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, clientSan);
                 TestManagedQwpServer primaryA = new TestManagedQwpServer(qwpACert, "events");
                 TestManagedQwpServer primaryB = new TestManagedQwpServer(qwpBCert, "events")) {

                ManagedBinding bindingA = bindingFor(
                        1L, 1L, NODE_A, 1L, 1L,
                        "wss://127.0.0.1:" + primaryA.getPort() + "/write/v4",
                        "qdb-a.managed.test"
                );
                primaryA.setExpectedBinding(bindingA.base64UrlBinding());
                ManagedCursor c1 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
                c5.setState(c1, LookupResult.active(bindingA, c1));

                ManagedBinding bindingB = bindingFor(
                        2L, 2L, NODE_B, 1L, 2L,
                        "wss://127.0.0.1:" + primaryB.getPort() + "/write/v4",
                        "qdb-b.managed.test"
                );
                primaryB.setExpectedBinding(bindingB.base64UrlBinding());

                String wssConnect = "wss::addr=127.0.0.1:" + c5.getPort()
                        + ";cluster=prod;authority=" + AUTH_ID
                        + ";tls_roots=" + caPath
                        + ";tls_cert=" + certPath
                        + ";tls_key=" + keyPath
                        + ";stale_after_ms=500;";

                try (Sender sender = Sender.builder(wssConnect)
                        .reconnectInitialBackoffMillis(50)
                        .reconnectMaxBackoffMillis(150)
                        .authTimeoutMillis(10_000)
                        .durableAckKeepaliveIntervalMillis(50)
                        .closeFlushTimeoutMillis(5_000)
                        .build()) {

                    long watchDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (c5.activeWatchCount() == 0 && System.nanoTime() < watchDeadlineNanos) {
                        Thread.sleep(20L);
                    }
                    Assert.assertTrue("background managed watch must attach", c5.activeWatchCount() >= 1);

                    primaryA.setHandshakeDelayMs(10_000L);
                    primaryA.setHoldDurableAcks(true);

                    sender.table("events").longColumn("v", 99).at(1_000_000L, ChronoUnit.MICROS);
                    long fsn = sender.flushAndGetSequence();
                    primaryA.disconnectAllClients();

                    long inflightDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (primaryA.handshakesSeen() < 2 && System.nanoTime() < inflightDeadlineNanos) {
                        Thread.sleep(20L);
                    }
                    Assert.assertTrue("reconnect attempt to Primary A must be in flight", primaryA.handshakesSeen() >= 2);

                    long cancelStartNanos = System.nanoTime();
                    ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 20L);
                    c5.setState(c2, LookupResult.active(bindingB, c2));

                    Assert.assertTrue("batch must complete on Primary B well before Primary A's 10s stall",
                            sender.awaitAckedFsn(fsn, 5_000L));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStartNanos);
                    Assert.assertTrue("stale in-flight connect must be cancelled promptly (< 6s), took " + elapsedMs + "ms",
                            elapsedMs < 6_000L);
                    Assert.assertTrue(primaryB.handshakesAccepted() >= 1);
                }
            }
        });
    }

    private static void assertHandshakeRefusedCode(Throwable thrown, String expectedErrorCode) {
        Throwable cur = thrown;
        while (cur != null) {
            if (cur instanceof QwpManagedHandshakeRefusedException) {
                Assert.assertEquals(expectedErrorCode, ((QwpManagedHandshakeRefusedException) cur).getErrorCode());
                return;
            }
            cur = cur.getCause();
        }
        Assert.fail("expected QwpManagedHandshakeRefusedException(" + expectedErrorCode + "), got: " + thrown);
    }

    private static ManagedBinding bindingFor(
            long epoch,
            long grantOrder,
            String nodeId,
            long gen,
            long endpointRev,
            String origin,
            String tlsIdentity
    ) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", STORAGE_NS),
                DB_ID,
                new ManagedIntentRef("op-" + epoch, DIGEST),
                epoch,
                new ManagedGrantRef("op-" + epoch, grantOrder, new ManagedIncarnation(nodeId, gen)),
                endpointRev,
                origin,
                tlsIdentity
        );
    }
}
