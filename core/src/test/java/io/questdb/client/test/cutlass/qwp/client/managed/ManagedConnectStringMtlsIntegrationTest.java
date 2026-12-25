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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchHandle;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchListener;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.sf.cursor.OrphanScanner;
import io.questdb.client.std.ObjList;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.Provider;
import java.security.Security;
import java.security.cert.CRL;
import java.security.cert.CRLException;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.CertificateFactorySpi;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;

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
 *       on watch withdrawal, hold a watch only while they connect, and refuse silent legacy downgrade and {@code endpoint_reuse}
 *       before sending any application bytes.</li>
 * </ul>
 */
public class ManagedConnectStringMtlsIntegrationTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    private static final String NODE_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    private static final String PRIMARY_NAME = "qdb-a.managed.test";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testAuthTimeoutEndsAStalledUpgradeWithoutAWatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("stalled-upgrade").toPath());
                 TestManagedQwpServer stalled = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 TestManagedQwpServer primaryA = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 TestManagedQwpServer primaryB = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.c5.setLimitsPerIdentity(8, 0);
                stalled.setHandshakeDelayMs(60_000L);
                cluster.publish(primaryA);
                try (Sender sender = cluster.senderBuilder(null).authTimeoutMillis(1_500).build()) {
                    cluster.publish(stalled);
                    primaryA.disconnectAllClients();
                    awaitAtLeast("stalled upgrades", 1, stalled::handshakesSeen);
                    cluster.publish(primaryB);
                    assertRowDelivered(sender, "t", 10_000L);
                }
            }
        });
    }

    @Test
    public void testBuilderClosesOnlyDiscoveryClientItCreated() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("client-ownership").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);

                ManagedDiscoveryClient created;
                try (Sender sender = cluster.senderBuilder(null).build()) {
                    created = ((QwpWebSocketSender) sender).getManagedDiscoveryClient();
                    Assert.assertTrue(created.lookupFresh(3_000L).isActive());
                }
                int lookupsBefore = cluster.c5.lookupCount();
                Assert.assertTrue("closed with its sender", created.lookupFresh(3_000L).isUnavailable());
                Assert.assertEquals("a closed client must not dial", lookupsBefore, cluster.c5.lookupCount());

                try (ManagedDiscoveryClient supplied = ManagedDiscoveryClient.fromConfig(cluster.connectString())) {
                    cluster.c5.setQuorumUnavailable(true);
                    try {
                        Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(supplied).build().close();
                        Assert.fail("build() must fail without a coordinator quorum");
                    } catch (QwpManagedDiscoveryUnavailableException expected) {
                        // expected
                    }
                    cluster.c5.setQuorumUnavailable(false);
                    Assert.assertTrue("the caller's client must stay open", supplied.lookupFresh(3_000L).isActive());
                }
            }
        });
    }

    @Test
    public void testCloseStopsADrainerThatLooksUpThePrimary() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isSilent : new boolean[]{false, true}) {
                String message = isSilent ? "silent coordinator" : "busy coordinator";
                try (Cluster cluster = new Cluster(tmp.newFolder().toPath());
                     StalledPrimary silent = new StalledPrimary();
                     TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                    Path sfDir = cluster.dir.resolve("sf");
                    // Every session of the identity is refused as busy.
                    cluster.c5.setLimitsPerIdentity(0, 0);
                    try (Sender leftover = cluster.senderBuilder(sfDir)
                            .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                            .closeFlushTimeoutMillis(0)
                            .build()) {
                        leftover.table("t").longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
                        leftover.flush();
                    }

                    String connectString = isSilent
                            ? cluster.connectString().replace(":" + cluster.c5.getPort() + ";", ":" + silent.port() + ";")
                            : cluster.connectString();
                    Sender closing = Sender.builder(connectString)
                            .storeAndForwardDir(sfDir.toString())
                            .senderId("s2")
                            .drainOrphans(true)
                            .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                            .build();
                    long elapsedMs;
                    try {
                        TestUtils.awaitThreadIn("qdb-orphan-drainer", "lookupFresh");
                    } finally {
                        long startNanos = System.nanoTime();
                        closing.close();
                        elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    }
                    Assert.assertTrue(message + ": close() took " + elapsedMs + " ms", elapsedMs < 1_500L);

                    // The slot is unlocked and its rows are left for the next drainer.
                    ObjList<String> orphans = OrphanScanner.scan(sfDir.toString(), "s2");
                    Assert.assertEquals(message, 1, orphans.size());
                    Assert.assertEquals(message, sfDir.resolve("s1"), Paths.get(orphans.get(0)));
                    cluster.c5.setLimitsPerIdentity(Integer.MAX_VALUE, Integer.MAX_VALUE);
                    cluster.publish(primary);
                    try (Sender next = Sender.builder(cluster.connectString())
                            .storeAndForwardDir(sfDir.toString())
                            .senderId("s3")
                            .drainOrphans(true)
                            .build()) {
                        awaitAtLeast(message + ", drained slots", 1,
                                () -> (int) ((QwpWebSocketSender) next).getTotalBackgroundDrainersSucceeded());
                    }
                    Assert.assertEquals(message, 1, primary.binaryFramesReceived());
                }
            }
        });
    }

    @Test
    public void testConnectTimeoutEndsAStalledConnectWithoutAWatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("no-watch").toPath());
                 StalledPrimary stalled = new StalledPrimary();
                 TestManagedQwpServer primaryA = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 TestManagedQwpServer primaryB = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.c5.setLimitsPerIdentity(8, 0);
                cluster.publish(primaryA);
                try (Sender sender = cluster.senderBuilder(null).connectTimeoutMillis(1_500).build()) {
                    cluster.publish(stalled.port());
                    primaryA.disconnectAllClients();
                    awaitAtLeast("stalled connects", 1, stalled::connectionCount);
                    awaitAtLeast("refused watches", 1, cluster.c5::refusedWatchCount);
                    cluster.publish(primaryB);
                    assertRowDelivered(sender, "t", 10_000L);
                }
            }
        });
    }

    @Test
    public void testDefaultBuildsOutnumberTheSessionsOfTheCoordinator() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int senders = 5;
            final ExecutorService builders = Executors.newFixedThreadPool(senders);
            try (Cluster cluster = new Cluster(tmp.newFolder("busy-coordinator").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 ManagedDiscoveryClient other = ManagedDiscoveryClient.fromConfig(cluster.connectString())) {
                cluster.publish(primary);
                cluster.c5.setLimitsPerIdentity(1, 1);
                List<Future<Sender>> built = new ArrayList<>();
                // Another client of the identity holds the only session until every sender was refused.
                try (WatchHandle ignored = other.watch(null, new IgnoringWatchListener())) {
                    awaitAtLeast("watches", 1, cluster.c5::activeWatchCount);
                    // The watch of a slow sender would take the session that its own lookup waits for.
                    cluster.c5.setLimitsPerIdentity(1, 0);
                    for (int i = 0; i < senders; i++) {
                        built.add(builders.submit(() -> cluster.senderBuilder(null).build()));
                    }
                    awaitAtLeast("refused sessions", senders, cluster.c5::refusedSessionCount);
                }
                Throwable failure = null;
                for (Future<Sender> future : built) {
                    try (Sender sender = future.get(30, TimeUnit.SECONDS)) {
                        assertRowDelivered(sender, "t");
                    } catch (ExecutionException e) {
                        failure = e.getCause();
                    }
                }
                if (failure != null) {
                    throw new AssertionError("build() must wait for the busy coordinator", failure);
                }
                Assert.assertEquals(senders, primary.handshakesAccepted());
            } finally {
                builders.shutdownNow();
            }
        });
    }

    @Test
    public void testFailedBuildReleasesSlotAndMemoryForCorrectedRetry() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("failed-build").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);

                String[] defects = {"discovery_tls_roots", "discovery_tls_cert", "discovery_tls_key", "database_id", "storage_namespace"};
                for (boolean isStoreAndForward : new boolean[]{true, false}) {
                    for (String defect : defects) {
                        String message = defect + ", store and forward: " + isStoreAndForward;
                        Path sfDir = isStoreAndForward ? cluster.dir.resolve("sf-" + defect) : null;
                        Path pem = cluster.dir.resolve(defect + ".pem");
                        byte[] pemBytes = Files.exists(pem) ? Files.readAllBytes(pem) : null;

                        Sender.LineSenderBuilder broken = cluster.senderBuilder(sfDir);
                        if ("database_id".equals(defect)) {
                            broken.managedDatabaseId("not-a-uuid");
                        } else if ("storage_namespace".equals(defect)) {
                            broken.managedStorageNamespace("sha256:short");
                        } else {
                            Files.delete(pem);
                        }

                        try {
                            broken.build().close();
                            Assert.fail("build() must fail: " + message);
                        } catch (RuntimeException e) {
                            if ("database_id".equals(defect)) {
                                Assert.assertEquals(
                                        "expectedDatabaseId must be a 36-char lowercase hyphenated UUID", e.getMessage());
                            } else if ("storage_namespace".equals(defect)) {
                                Assert.assertEquals(
                                        "expectedStorageNamespace must have format sha256:<64 lowercase hex>", e.getMessage());
                            } else {
                                Assert.assertTrue(message + ": " + e, e instanceof ManagedDiscoveryConfigException);
                                Assert.assertEquals(message, defect, ((ManagedDiscoveryConfigException) e).getDetailKey());
                            }
                        }
                        if (isStoreAndForward) {
                            Assert.assertFalse("a failed build() must not create sf_dir: " + message, Files.exists(sfDir));
                        }

                        if (pemBytes != null) {
                            Files.write(pem, pemBytes);
                        }
                        try (Sender sender = cluster.senderBuilder(sfDir)
                                .managedDatabaseId(DB_ID)
                                .managedStorageNamespace(STORAGE_NS)
                                .build()) {
                            assertRowDelivered(sender, "t");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFailoverReachesEverySenderWhenWatchesRunOut() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final List<Sender> senders = new ArrayList<>();
            try (Cluster cluster = new Cluster(tmp.newFolder("watch-limit").toPath());
                 StalledPrimary stalled = new StalledPrimary();
                 TestManagedQwpServer primaryA = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 TestManagedQwpServer primaryB = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.c5.setLimitsPerIdentity(8, 2);
                cluster.publish(primaryA);
                try {
                    for (int i = 0; i < 3; i++) {
                        senders.add(cluster.senderBuilder(null).build());
                    }
                    cluster.publish(stalled.port());
                    primaryA.disconnectAllClients();
                    awaitAtLeast("stalled connects", 3, stalled::connectionCount);
                    awaitAtLeast("watches", 2, cluster.c5::activeWatchCount);
                    awaitAtLeast("refused watches", 1, cluster.c5::refusedWatchCount);

                    // The senders with a watch leave at once and free it for the third one, well before the 15 s
                    // that bound a connect without one.
                    long startNanos = System.nanoTime();
                    cluster.publish(primaryB);
                    for (Sender sender : senders) {
                        assertRowDelivered(sender, "t", 14_000L);
                    }
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("took " + elapsedMs + " ms", elapsedMs < 10_000L);
                } finally {
                    for (Sender sender : senders) {
                        sender.close();
                    }
                }
            }
        });
    }

    @Test
    public void testFailoverSkipsASilentCoordinatorBeforeTheLeader() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("silent-first").toPath());
                 StalledPrimary silentCoordinator = new StalledPrimary();
                 StalledPrimary stalled = new StalledPrimary();
                 TestManagedQwpServer primaryA = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t");
                 TestManagedQwpServer primaryB = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primaryA);
                String connectString = cluster.connectString()
                        .replace("discovery=", "discovery=127.0.0.1:" + silentCoordinator.port() + ",");
                try (Sender sender = Sender.builder(connectString).build()) {
                    cluster.publish(stalled.port());
                    primaryA.disconnectAllClients();
                    awaitAtLeast("stalled connects", 1, stalled::connectionCount);

                    // Only the watch ends the stalled connect before its 15 s are over.
                    cluster.publish(primaryB);
                    assertRowDelivered(sender, "t", 6_000L);
                }
            }
        });
    }

    @Test
    public void testManagedConnectCarriesTheOwner() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("owner").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);
                try (Sender sender = cluster.senderBuilder(null).ownedBy("team_a").build()) {
                    assertRowDelivered(sender, "t");
                }
                Assert.assertEquals("team_a", primary.lastRequestHeaders().get("x-qwp-owned-by"));
            }
        });
    }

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
                c5.setState(c1, lookupActive(b1, c1));

                // Identity omitted -> auto-extracted from single SPIFFE URI SAN.
                String wssConnect = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + clientCertPath
                        + ";discovery_tls_key=" + clientKeyPath
                        + ";discovery_stale_after_ms=300;";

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
                    BlockingQueue<DiscoverySnapshot> projections = new LinkedBlockingQueue<>();
                    BlockingQueue<String> resnapshots = new LinkedBlockingQueue<>();
                    CountDownLatch staleLatch = new CountDownLatch(1);
                    AtomicLong observedSilence = new AtomicLong(-1L);

                    try (WatchHandle watch = client.watch(null, new WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            projections.offer(snapshot);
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
                        DiscoverySnapshot snap = projections.poll(3, TimeUnit.SECONDS);
                        Assert.assertNotNull(snap);
                        Assert.assertEquals(PrimaryProjection.Kind.ACTIVE, snap.primary().kind());
                        Assert.assertEquals(b1, snap.primary().binding());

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
                        c5.setState(c2, lookupActive(b2, c2));

                        DiscoverySnapshot ev = projections.poll(3, TimeUnit.SECONDS);
                        Assert.assertNotNull(ev);
                        Assert.assertEquals(PrimaryProjection.Kind.ACTIVE, ev.primary().kind());
                        Assert.assertEquals(b2, ev.primary().binding());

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
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
    public void testPrimaryCertificateMustMatchPublishedTlsIdentity() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("tls-identity").toPath());
                 // Valid for the address the client dials, but it names another node.
                 TestManagedQwpServer otherNode = cluster.newPrimary(new String[]{"qdb-b.managed.test"}, "t", "127.0.0.1");
                 // Names the published node, but is not valid for the address.
                 TestManagedQwpServer publishedNode = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {

                cluster.publish(otherNode);
                try {
                    cluster.senderBuilder(null).build().close();
                    Assert.fail("a certificate without the published tls_identity must be refused");
                } catch (RuntimeException e) {
                    Throwable cause = e;
                    while (cause != null && !String.valueOf(cause.getMessage()).contains("could not start TLS session")) {
                        cause = cause.getCause();
                    }
                    Assert.assertNotNull("expected a TLS failure, got: " + e, cause);
                }
                Assert.assertEquals("no request may be sent to the wrong node", 0, otherNode.handshakesSeen());

                cluster.publish(publishedNode);
                try (Sender sender = cluster.senderBuilder(null).build()) {
                    assertRowDelivered(sender, "t");
                }
            }
        });
    }

    @Test
    public void testQuarantinedSlotReconnectsWithOpenDiscoveryClient() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("quarantine").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);
                Path sfDir = cluster.dir.resolve("sf");
                Path slot = sfDir.resolve("s1");

                // Acknowledge and trim the frames that registered the first symbols, keep one
                // frame unacknowledged, then drop the dictionary. Nothing holds the first
                // symbols any more, so the slot cannot be replayed.
                try (Sender sender = cluster.senderBuilder(sfDir)
                        .storeAndForwardMaxSegmentBytes(256)
                        .closeFlushTimeoutMillis(0)
                        .build()) {
                    long fsn = -1;
                    for (int i = 0; i < 11; i++) {
                        sender.table("t").symbol("s", "sym-" + i).longColumn("v", i).atNow();
                        fsn = sender.flushAndGetSequence();
                    }
                    Assert.assertTrue(sender.awaitAckedFsn(fsn, 10_000L));
                    primary.setHoldDurableAcks(true);
                    sender.table("t").symbol("s", "sym-11").longColumn("v", 11).atNow();
                    sender.flush();

                    Path headSegment = slot.resolve("sf-initial.sfa");
                    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (Files.exists(headSegment) && System.nanoTime() < deadlineNanos) {
                        Thread.sleep(5L);
                    }
                    Assert.assertFalse("acknowledged head segment must be trimmed", Files.exists(headSegment));
                }
                Path dict = slot.resolve(".symbol-dict");
                Files.write(dict, Arrays.copyOf(Files.readAllBytes(dict), 8));
                primary.setHoldDurableAcks(false);

                // The first connect closes its discovery client together with the slot it gives up.
                try (Sender sender = cluster.senderBuilder(sfDir).build()) {
                    assertRowDelivered(sender, "t");
                }
                Assert.assertTrue("the slot must have been set aside",
                        Files.isDirectory(sfDir.resolve("s1.unreplayable-0")));
            }
        });
    }

    @Test
    public void testReloadLogsNameTheReasonAndNoFileContent() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("reload-logs").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);
                String unusable = "WARN managed discovery cannot use the TLS files on disk, keeping the last good set: ";
                Path cert = cluster.dir.resolve("discovery_tls_cert.pem");
                String loaded = "INFO managed discovery loaded rotated TLS files [discovery_tls_cert=" + cert + ']';
                CertAndKey next = ManagedTestPki.issueLeaf(cluster.ca, "sender", new String[]{Cluster.CLIENT_NAME}, null, null);
                CertAndKey stranger = ManagedTestPki.issueLeaf(cluster.ca, "sender", new String[]{"other.managed.test"}, null, null);
                String key = LeafCertificateIdentityTest.keyForms(next)[0][1];

                try (ManagedDiscoveryClient client = ManagedDiscoveryClient.fromConfig(
                        cluster.connectString() + "discovery_identity=" + Cluster.CLIENT_NAME + ';')) {
                    assertLookupLogs(client, key);

                    cluster.writeClient(next);
                    assertLookupLogs(client, key, loaded);
                    assertLookupLogs(client, key);

                    cluster.writeClient(stranger);
                    assertLookupLogs(client, key, unusable + "the value of discovery_identity does not match any valid DNS or URI SAN of the first"
                            + " certificate in discovery_tls_cert");

                    // Only the exceptions of this package are known not to quote the files.
                    Provider defective = new DefectiveCertificateProvider("quotes " + key);
                    Security.insertProviderAt(defective, 1);
                    try {
                        assertLookupLogs(client, key, unusable + "java.lang.IllegalStateException");
                    } finally {
                        Security.removeProvider(defective.getName());
                    }

                    cluster.writeClient(next);
                    Files.write(cert, next.keyPem().getBytes(StandardCharsets.US_ASCII));
                    assertLookupLogs(client, key, unusable + "failed to parse X.509 certificate PEM [" + cert
                            + "]: it holds a private key; keep only certificates in this file");
                    cluster.writeClient(next);
                    assertLookupLogs(client, key);

                    // Files were read through these paths before, so they are paths and may be shown.
                    for (String option : new String[]{"discovery_tls_roots", "discovery_tls_cert", "discovery_tls_key"}) {
                        Path path = cluster.dir.resolve(option + ".pem");
                        byte[] content = Files.readAllBytes(path);
                        Files.delete(path);
                        assertLookupLogs(client, key, unusable + "failed to read " + option + " from '" + path + "': " + path);
                        Files.write(path, content);
                        assertLookupLogs(client, key);
                    }
                }
            }
        });
    }

    @Test
    public void testRunningSenderReportsAKeyInTheCertificateFileWithoutShowingIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            BlockingQueue<SenderConnectionEvent> events = new LinkedBlockingQueue<>();
            try (Cluster cluster = new Cluster(tmp.newFolder("reload-events").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);
                Path cert = cluster.dir.resolve("discovery_tls_cert.pem");
                Path key = cluster.dir.resolve("discovery_tls_key.pem");
                try (Sender sender = cluster.senderBuilder(null)
                        .reconnectInitialBackoffMillis(50)
                        .reconnectMaxBackoffMillis(200)
                        .closeFlushTimeoutMillis(0)
                        .connectionListener(events::add)
                        .build()) {
                    assertRowDelivered(sender, "t");
                    String keyPem = new String(Files.readAllBytes(key), StandardCharsets.US_ASCII);
                    String keyBody = keyPem.substring(keyPem.indexOf('\n') + 1, keyPem.indexOf('\n') + 65);
                    Files.write(cert, keyPem.getBytes(StandardCharsets.US_ASCII));
                    cluster.c5.revokeIdentity(Cluster.CLIENT_NAME);
                    primary.disconnectAllClients();

                    String note = "; the TLS files on disk are unusable: failed to parse X.509 certificate PEM [" + cert
                            + "]: it holds a private key; keep only certificates in this file";
                    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    // A failed round reaches health() after its event, so the second event says that the first is there.
                    for (int found = 0; found < 2; ) {
                        SenderConnectionEvent event = events.poll(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
                        Assert.assertNotNull("no event names the unusable file", event);
                        if (event.getCause() != null) {
                            StringWriter trace = new StringWriter();
                            event.getCause().printStackTrace(new PrintWriter(trace, true));
                            Assert.assertFalse("the event holds the key", LeafCertificateIdentityTest.hasPartOf(trace.toString() + event, keyBody));
                            found += String.valueOf(event.getCause().getMessage()).endsWith(note) ? 1 : 0;
                        }
                    }

                    // health() shows the start of the same text.
                    String health = sender.health().getLastFailure().getMessage();
                    Assert.assertTrue(health, health.contains("; the TLS files on disk"));
                    Assert.assertFalse("health() holds the key", LeafCertificateIdentityTest.hasPartOf(health, keyBody));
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
                c5.setState(c1, lookupActive(bindingA, c1));

                ManagedBinding bindingB = bindingFor(
                        2L, 2L, NODE_B, 1L, 2L,
                        "wss://127.0.0.1:" + primaryB.getPort() + "/write/v4",
                        "qdb-b.managed.test"
                );
                primaryB.setExpectedBinding(bindingB.base64UrlBinding());

                // Configured SOLELY via unified wss::discovery= connect string (identity omitted -> auto-extracted!).
                String wssConnect = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + clientCertPath
                        + ";discovery_tls_key=" + clientKeyPath
                        + ";discovery_stale_after_ms=500;";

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
                    c5.setState(c2, lookupActive(bindingB, c2));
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
                c5.setState(c1, lookupActive(binding, c1));

                String wssConnect = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + certPath
                        + ";discovery_tls_key=" + keyPath + ";";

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
    public void testSenderRefusesPrimaryOutsidePinnedDatabaseOrStorageNamespace() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Cluster cluster = new Cluster(tmp.newFolder("pins").toPath());
                 TestManagedQwpServer primary = cluster.newPrimary(new String[]{PRIMARY_NAME}, "t")) {
                cluster.publish(primary);

                // Columns: database id, storage namespace.
                String[][] wrongPins = {
                        {"33333333-3333-4333-8333-333333333333", null},
                        {null, "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"},
                };
                for (String[] pins : wrongPins) {
                    int lookupsBefore = cluster.c5.lookupCount();
                    try {
                        cluster.senderBuilder(null)
                                .managedDatabaseId(pins[0])
                                .managedStorageNamespace(pins[1])
                                .build()
                                .close();
                        Assert.fail("primary outside the pins must be refused: " + Arrays.toString(pins));
                    } catch (RuntimeException e) {
                        Throwable cause = e;
                        while (cause != null && !(cause instanceof QwpManagedDiscoveryUnavailableException)) {
                            cause = cause.getCause();
                        }
                        Assert.assertNotNull("expected QwpManagedDiscoveryUnavailableException, got: " + e, cause);
                    }
                    Assert.assertTrue("the coordinator must have answered", cluster.c5.lookupCount() > lookupsBefore);
                    Assert.assertEquals("the primary must not be dialed", 0, primary.handshakesSeen());
                }

                try (Sender sender = cluster.senderBuilder(null)
                        .managedDatabaseId(DB_ID)
                        .managedStorageNamespace(STORAGE_NS)
                        .build()) {
                    assertRowDelivered(sender, "t");
                }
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
                c5.setState(c1, lookupActive(bindingLegacy, c1));

                String wssConnect = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + certPath
                        + ";discovery_tls_key=" + keyPath + ";";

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
                c5.setState(c2, lookupActive(bindingCurrent, c2));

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
                c5.setState(c1, lookupActive(bindingA, c1));

                ManagedBinding bindingB = bindingFor(
                        2L, 2L, NODE_B, 1L, 2L,
                        "wss://127.0.0.1:" + primaryB.getPort() + "/write/v4",
                        "qdb-b.managed.test"
                );
                primaryB.setExpectedBinding(bindingB.base64UrlBinding());

                String wssConnect = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + certPath
                        + ";discovery_tls_key=" + keyPath
                        + ";discovery_stale_after_ms=500;";

                try (Sender sender = Sender.builder(wssConnect)
                        .reconnectInitialBackoffMillis(50)
                        .reconnectMaxBackoffMillis(150)
                        .authTimeoutMillis(10_000)
                        .durableAckKeepaliveIntervalMillis(50)
                        .closeFlushTimeoutMillis(5_000)
                        .build()) {

                    awaitNoWatch(c5);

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
                    awaitAtLeast("watches of the slow connect round", 1, c5::activeWatchCount);

                    long cancelStartNanos = System.nanoTime();
                    ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 20L);
                    c5.setState(c2, lookupActive(bindingB, c2));

                    Assert.assertTrue("batch must complete on Primary B well before Primary A's 10s stall",
                            sender.awaitAckedFsn(fsn, 5_000L));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStartNanos);
                    Assert.assertTrue("stale in-flight connect must be cancelled promptly (< 6s), took " + elapsedMs + "ms",
                            elapsedMs < 6_000L);
                    Assert.assertTrue(primaryB.handshakesAccepted() >= 1);
                    awaitNoWatch(c5);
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

    /**
     * Expects a lookup to succeed and to log exactly {@code expected} at INFO or above, without {@code secret}.
     */
    private static void assertLookupLogs(ManagedDiscoveryClient client, String secret, String... expected) throws Exception {
        List<ILoggingEvent> events = TestUtils.captureLog(CoordinatorDiscoveryClient.class, Level.INFO, () -> {
            LookupResult res = client.lookupFresh(10_000L);
            Assert.assertTrue("got " + res, res.isActive());
        });
        List<String> lines = new ArrayList<>();
        for (ILoggingEvent event : events) {
            lines.add(event.getLevel() + " " + event.getFormattedMessage());
            Assert.assertNull("the log would print the whole exception", event.getThrowableProxy());
        }
        Assert.assertFalse("the log holds the key", LeafCertificateIdentityTest.hasPartOf(lines.toString(), secret));
        Assert.assertEquals(Arrays.asList(expected), lines);
    }

    private static void assertRowDelivered(Sender sender, String table) {
        assertRowDelivered(sender, table, 5_000L);
    }

    private static void assertRowDelivered(Sender sender, String table, long timeoutMillis) {
        sender.table(table).longColumn("v", 1).at(1_000_000L, ChronoUnit.MICROS);
        long fsn = sender.flushAndGetSequence();
        Assert.assertTrue("row must be acknowledged as durable", sender.awaitAckedFsn(fsn, timeoutMillis));
    }

    private static void awaitAtLeast(String what, int expected, IntSupplier actual) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (actual.getAsInt() < expected && System.nanoTime() < deadlineNanos) {
            Thread.sleep(5L);
        }
        Assert.assertTrue(what + ": " + actual.getAsInt() + ", expected at least " + expected, actual.getAsInt() >= expected);
    }

    /**
     * Expects a connected sender to hold no watch, once the coordinator has noticed that the last one is closed.
     */
    private static void awaitNoWatch(TestC5DiscoveryServer coordinator) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (coordinator.activeWatchCount() > 0 && System.nanoTime() < deadlineNanos) {
            Thread.sleep(5L);
        }
        Assert.assertEquals("a connected sender must not watch", 0, coordinator.activeWatchCount());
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

    private static LookupResult lookupActive(ManagedBinding binding, ManagedCursor cursor) {
        DiscoveryServer primaryServer = new DiscoveryServer(
                binding.grant().owner().nodeId(),
                binding.grant().owner().generation(),
                binding.endpointRevision(),
                DiscoveryServerRole.PRIMARY,
                binding.qwpOrigin(),
                binding.tlsIdentity(),
                null,
                true
        );
        return LookupResult.ok(
                new DiscoverySnapshot(PrimaryProjection.active(binding), Collections.singletonList(primaryServer)),
                cursor
        );
    }

    /**
     * A coordinator, a CA and one sender's PEM files, named after their connect string keys.
     */
    private static final class Cluster implements Closeable {
        private static final String CLIENT_NAME = "sender.managed.test";
        private final TestC5DiscoveryServer c5;
        private final CertAndKey ca;
        private final Path dir;
        private long epoch;

        private Cluster(Path dir) throws Exception {
            this.dir = dir;
            ca = ManagedTestPki.createCa("ca");
            CertAndKey client = ManagedTestPki.issueLeaf(ca, "sender", new String[]{CLIENT_NAME}, null, null);
            ca.writeCert(dir, "discovery_tls_roots.pem");
            client.writeCert(dir, "discovery_tls_cert.pem");
            client.writeKey(dir, "discovery_tls_key.pem");
            c5 = new TestC5DiscoveryServer(
                    ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"}),
                    ca, AUTH_ID, CLIENT_NAME);
        }

        @Override
        public void close() {
            c5.close();
        }

        private String connectString() {
            return "wss::discovery=127.0.0.1:" + c5.getPort()
                    + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID
                    + ";discovery_tls_roots=" + dir.resolve("discovery_tls_roots.pem")
                    + ";discovery_tls_cert=" + dir.resolve("discovery_tls_cert.pem")
                    + ";discovery_tls_key=" + dir.resolve("discovery_tls_key.pem") + ";";
        }

        private ManagedBinding nextBinding(int port) {
            epoch++;
            return bindingFor(epoch, epoch, NODE_A, epoch, epoch, "wss://127.0.0.1:" + port + "/write/v4", PRIMARY_NAME);
        }

        private TestManagedQwpServer newPrimary(String[] dnsNames, String table, String... ips) throws Exception {
            return new TestManagedQwpServer(ManagedTestPki.issueLeaf(ca, "primary", dnsNames, null, ips), table);
        }

        private void publish(TestManagedQwpServer primary) {
            ManagedBinding binding = nextBinding(primary.getPort());
            primary.setExpectedBinding(binding.base64UrlBinding());
            publish(binding);
        }

        private void publish(int port) {
            publish(nextBinding(port));
        }

        private void publish(ManagedBinding binding) {
            ManagedCursor cursor = new ManagedCursor(AUTH_ID, DB_ID, epoch, epoch, 10L * epoch);
            c5.setState(cursor, lookupActive(binding, cursor));
        }

        private Sender.LineSenderBuilder senderBuilder(Path sfDir) {
            Sender.LineSenderBuilder builder = Sender.builder(connectString());
            return sfDir == null ? builder : builder.storeAndForwardDir(sfDir.toString()).senderId("s1");
        }

        private void writeClient(CertAndKey client) throws Exception {
            client.writeCert(dir, "discovery_tls_cert.pem");
            client.writeKey(dir, "discovery_tls_key.pem");
        }
    }

    private static final class DefectiveCertificateFactory extends CertificateFactorySpi {
        private final String text;

        private DefectiveCertificateFactory(String text) {
            this.text = text;
        }

        @Override
        public CRL engineGenerateCRL(InputStream in) throws CRLException {
            return jdkFactory().generateCRL(in);
        }

        @Override
        public Collection<? extends CRL> engineGenerateCRLs(InputStream in) throws CRLException {
            return jdkFactory().generateCRLs(in);
        }

        @Override
        public Certificate engineGenerateCertificate(InputStream in) throws CertificateException {
            return jdkFactory().generateCertificate(in);
        }

        @Override
        public Collection<? extends Certificate> engineGenerateCertificates(InputStream in) {
            return Collections.singletonList(
                    new LeafCertificateIdentityTest.UnreadableSanCertificate(new IllegalStateException(text)));
        }

        private static CertificateFactory jdkFactory() {
            try {
                return CertificateFactory.getInstance("X.509", "SUN");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }

    /**
     * Its certificates fail with an unchecked exception. TLS reads each certificate on its own and gets good ones.
     */
    private static final class DefectiveCertificateProvider extends Provider {
        @SuppressWarnings("deprecation")
        private DefectiveCertificateProvider(String text) {
            super("DefectiveCertificate", 1.0, "test");
            putService(new Service(this, "CertificateFactory", "X.509", DefectiveCertificateFactory.class.getName(), null, null) {
                @Override
                public Object newInstance(Object constructorParameter) {
                    return new DefectiveCertificateFactory(text);
                }
            });
        }
    }

    private static final class IgnoringWatchListener implements WatchListener {
        @Override
        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        }

        @Override
        public void onResnapshotRequired(String reason) {
        }
    }

    /**
     * Accepts connections and then stalls in the TLS handshake.
     */
    private static final class StalledPrimary implements Closeable {
        private final List<Socket> connections = new CopyOnWriteArrayList<>();
        private final ServerSocket serverSocket = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));

        private StalledPrimary() throws IOException {
            Thread acceptThread = new Thread(() -> {
                try {
                    while (true) {
                        connections.add(serverSocket.accept());
                    }
                } catch (IOException ignored) {
                    // closed
                }
            }, "stalled-primary-accept");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            for (Socket connection : connections) {
                connection.close();
            }
        }

        private int connectionCount() {
            return connections.size();
        }

        private int port() {
            return serverSocket.getLocalPort();
        }
    }
}
