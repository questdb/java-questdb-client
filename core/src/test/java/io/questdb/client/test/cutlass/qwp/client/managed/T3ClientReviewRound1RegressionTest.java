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

import io.questdb.client.ConnectionHealth;
import io.questdb.client.Query;
import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpNoEligibleServerException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.TopologyEndpointRouter;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorWatchStateMachine;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedConnectFencer;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.managed.SharedDiscoveryHub;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SlotLock;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SlotLockContentionException;
import io.questdb.client.impl.ConfigErrorText;
import io.questdb.client.impl.ConfigString;
import io.questdb.client.impl.ConfigView;
import io.questdb.client.test.cutlass.qwp.client.TestPorts.ClosedPort;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive regression tests for every finding admitted in Level 3 review-pr Round 1
 * ({@code R1-C01}..{@code R1-C15}, {@code R1-M01}..{@code R1-M05}).
 */
public class T3ClientReviewRound1RegressionTest {

    private static final String AUTH_A = "11111111-1111-4111-8111-111111111111";
    private static final String AUTH_B = "99999999-9999-4999-8999-999999999999";
    private static final String DB_A = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_P1 = "10000000-0000-4000-8000-000000000001";
    private static final String NODE_R3 = "20000000-0000-4000-8000-000000000003";
    private static final String NODE_R1 = "20000000-0000-4000-8000-000000000002";
    private static final String NODE_R2 = "30000000-0000-4000-8000-000000000003";
    private static final String NS_A = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String NS_B = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    /**
     * R1-C01 (L01): When watch transitions connected S1 from read_ready=true -> false with the same
     * (nodeId, gen, rev) while same-zone peer S2 has read_ready=true, QwpQueryClient shifts reads
     * cleanly onto S2 on the next query without thrashing back to S1.
     */
    @Test
    public void testR1C01_ReadReadyFalseShiftsTrafficToReadyPeerWithoutThrash() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c01").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey s1Cert = ManagedTestPki.issueLeaf(ca, "s1", new String[]{"s1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey s2Cert = ManagedTestPki.issueLeaf(ca, "s2", new String[]{"s2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer s1 = new TestManagedQwpQueryServer(
                         s1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t");
                 TestManagedQwpQueryServer s2 = new TestManagedQwpQueryServer(
                         s2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 202L, "t")) {

                DiscoveryServer d1Ready = replica(NODE_R1, 1L, 1L, s1.getPort(), "s1.internal", "eu-west-1a", true);
                DiscoveryServer d2Ready = replica(NODE_R2, 1L, 1L, s2.getPort(), "s2.internal", "eu-west-1a", true);
                // Start with only S1 so the client deterministically connects to S1 first.
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1Ready)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;zone=eu-west-1a;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    Assert.assertEquals(101L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(1, s1.readHandshakes());
                    Assert.assertEquals(0, s2.readHandshakes());
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                    // Watch flips S1 read_ready=false (same nodeId/gen/rev) and advertises S2 read_ready=true.
                    DiscoveryServer d1NotReady = replica(NODE_R1, 1L, 1L, s1.getPort(), "s1.internal", "eu-west-1a", false);
                    c5.setState(cursor(AUTH_A, 2L),
                            DiscoverySnapshot.noActive("none", Arrays.asList(d1NotReady, d2Ready)));
                    awaitTrue(qc::isReconnectNeededForTest, 5_000L);

                    // Queries #2, #3, #4 MUST move to S2 and reuse a single persistent connection to S2!
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 2"));
                    Assert.assertTrue(qc.isConnected());
                    Assert.assertFalse(qc.isReconnectNeededForTest());
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 3"));
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 4"));
                    Assert.assertEquals(1, s1.readHandshakes());
                    Assert.assertEquals(1, s2.readHandshakes());
                    Assert.assertEquals(3, s2.queryCount());
                }
            }
        });
    }

    /**
     * R1-C02 (L02): Fallback connect to a read_ready=false server does NOT latch reconnectNeeded=true,
     * reuses the single persistent connection across queries, and shifts cleanly once a new
     * read_ready=true peer appears via watch.
     */
    @Test
    public void testR1C02_FallbackToReadReadyFalseReusesConnectionUntilReadyPeerAppears() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c02").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1Down = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t");
                 TestManagedQwpQueryServer r2Fallback = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 202L, "t")) {
                r1Down.setRejectConnections(true);

                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1Down.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer d2 = replica(NODE_R2, 1L, 1L, r2Fallback.getPort(), "r2.internal", "eu-west-1a", false);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Arrays.asList(d1, d2)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;zone=eu-west-1a;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    Assert.assertTrue(qc.isConnected());
                    Assert.assertEquals(NODE_R2, qc.getConnectedDiscoveryServer().nodeId());
                    Assert.assertFalse("fallback read_ready=false connect must not immediately latch reconnectNeeded",
                            qc.isReconnectNeededForTest());
                    Assert.assertEquals(1, r2Fallback.readHandshakes());

                    // 3 consecutive queries MUST reuse the single fallback connection!
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 2"));
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 3"));
                    Assert.assertEquals(1, r2Fallback.readHandshakes());
                    Assert.assertTrue(qc.isConnected());

                    // Now r1 recovers with bumped endpoint_revision=2 -> watch invalidates fallback r2!
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                    r1Down.setRejectConnections(false);
                    DiscoveryServer d1Recovered = replica(NODE_R1, 1L, 2L, r1Down.getPort(), "r1.internal", "eu-west-1a", true);
                    c5.setState(cursor(AUTH_A, 2L),
                            DiscoverySnapshot.noActive("none", Arrays.asList(d1Recovered, d2)));
                    awaitTrue(qc::isReconnectNeededForTest, 5_000L);
                    Assert.assertEquals(101L, executeSingleLong(qc, "SELECT 4"));
                    Assert.assertEquals(NODE_R1, qc.getConnectedDiscoveryServer().nodeId());
                }
            }
        });
    }

    /**
     * R1-C03 & R1-C04 (L03a/L03b): SharedDiscoveryHub delivers atomic non-torn (cursor, snapshot)
     * pairs, serializes callbacks monotonically without concurrent/out-of-order delivery, honors
     * afterCursor, suppresses stale/regressed fan-out, replays active viewStale to late subscribers,
     * and prevents close() vs watch() subscriber leak/post-close replay.
     */
    @Test
    public void testR1C03C04_SharedDiscoveryHubAtomicityOrderingStaleReplayAndCloseRace() throws Exception {
        // 1. Stress test: no torn (cursor, snapshot) pairs, no concurrent callbacks, no index regressions.
        final AtomicReference<ManagedDiscoveryClient.WatchListener> hubListenerRef =
                new AtomicReference<ManagedDiscoveryClient.WatchListener>();
        final AtomicBoolean delegateStale = new AtomicBoolean(false);
        ManagedDiscoveryClient stubDelegate = new ManagedDiscoveryClient() {
            @Override
            public void close() {
            }

            @Override
            public LookupResult lookupFresh(long timeoutMs) {
                return LookupResult.unavailable("authority_unavailable");
            }

            @Override
            public String resolvedIdentity() {
                return null;
            }

            @Override
            public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                hubListenerRef.set(listener);
                return new WatchHandle() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean isViewStale() {
                        return delegateStale.get();
                    }
                };
            }
        };

        try (SharedDiscoveryHub hub = new SharedDiscoveryHub(stubDelegate, false)) {
            ManagedDiscoveryClient.WatchListener upstream = hubListenerRef.get();
            Assert.assertNotNull(upstream);

            final AtomicBoolean stop = new AtomicBoolean(false);
            final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
            final ManagedCursor[] cursors = new ManagedCursor[200];
            final DiscoverySnapshot[] snaps = new DiscoverySnapshot[200];
            for (int i = 0; i < 200; i++) {
                long idx = i + 1L;
                cursors[i] = cursor(AUTH_A, idx);
                ManagedBinding b = makeBinding(NODE_P1, idx, 1L, "wss://p.internal:9443", "p.internal");
                snaps[i] = DiscoverySnapshot.activePrimaryOnly(b, "az-a", true);
            }

            Thread writer = new Thread(() -> {
                for (int i = 0; i < 200 && !stop.get(); i++) {
                    upstream.onProjection(cursors[i], snaps[i]);
                }
                stop.set(true);
            });
            writer.start();

            while (!stop.get()) {
                final ManagedConnectFencer fencer = new ManagedConnectFencer();
                final AtomicInteger activeCallbacks = new AtomicInteger(0);
                final AtomicLong lastIdx = new AtomicLong(0);
                ManagedDiscoveryClient.WatchHandle h = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        if (activeCallbacks.incrementAndGet() > 1) {
                            failure.compareAndSet(null, new AssertionError("concurrent onProjection callback"));
                        }
                        try {
                            long gen = s.activeBinding().grant().owner().generation();
                            if (gen != c.index()) {
                                failure.compareAndSet(null, new AssertionError(
                                        "torn pair: cursor.index=" + c.index() + " vs snap.gen=" + gen));
                            }
                            long prev = lastIdx.getAndSet(c.index());
                            if (c.index() <= prev) {
                                failure.compareAndSet(null, new AssertionError(
                                        "non-monotonic delivery: prev=" + prev + " cur=" + c.index()));
                            }
                            fencer.observeProjection(c, s);
                        } catch (Throwable t) {
                            failure.compareAndSet(null, t);
                        } finally {
                            activeCallbacks.decrementAndGet();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                h.close();
            }
            writer.join(5_000L);
            if (failure.get() != null) {
                throw new AssertionError("SharedDiscoveryHub concurrency violation", failure.get());
            }

            // 2. afterCursor filtering & stale-projection suppression.
            final List<Long> afterEvents = new CopyOnWriteArrayList<Long>();
            ManagedDiscoveryClient.WatchHandle hAfter = hub.sharedClient().watch(cursor(AUTH_A, 205L),
                    new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                            afterEvents.add(Long.valueOf(c.index()));
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                        }
                    });
            // Regressed event (index=50 < latest 200) and events <= afterCursor (205) must NOT be delivered.
            upstream.onProjection(cursors[49], snaps[49]);
            ManagedBinding b205 = makeBinding(NODE_P1, 205L, 1L, "wss://p.internal:9443", "p.internal");
            upstream.onProjection(cursor(AUTH_A, 205L), DiscoverySnapshot.activePrimaryOnly(b205, "az-a", true));
            Assert.assertTrue("events <= afterCursor or regressed must not be delivered, got " + afterEvents,
                    afterEvents.isEmpty());
            ManagedBinding b206 = makeBinding(NODE_P1, 206L, 1L, "wss://p.internal:9443", "p.internal");
            upstream.onProjection(cursor(AUTH_A, 206L), DiscoverySnapshot.activePrimaryOnly(b206, "az-a", true));
            Assert.assertEquals(Collections.singletonList(Long.valueOf(206L)), afterEvents);
            hAfter.close();

            // 3. Active viewStale state is replayed to late-attaching subscribers!
            delegateStale.set(true);
            upstream.onViewStale(31_000L);
            final AtomicInteger lateStaleCount = new AtomicInteger();
            final AtomicInteger lateProjCount = new AtomicInteger();
            ManagedDiscoveryClient.WatchHandle hLate = hub.sharedClient().watch(null,
                    new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                            lateProjCount.incrementAndGet();
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                            lateStaleCount.incrementAndGet();
                        }
                    });
            Assert.assertEquals(1, lateProjCount.get());
            Assert.assertEquals("late subscriber must receive active viewStale replay", 1, lateStaleCount.get());
            hLate.close();
        }

        // 4. close() vs watch() race: no replay may execute after close() returns.
        for (int trial = 0; trial < 50; trial++) {
            final AtomicReference<ManagedDiscoveryClient.WatchListener> lRef =
                    new AtomicReference<ManagedDiscoveryClient.WatchListener>();
            ManagedDiscoveryClient d = new ManagedDiscoveryClient() {
                @Override
                public void close() {
                }

                @Override
                public LookupResult lookupFresh(long timeoutMs) {
                    return LookupResult.unavailable("authority_unavailable");
                }

                @Override
                public String resolvedIdentity() {
                    return null;
                }

                @Override
                public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                    lRef.set(listener);
                    return new WatchHandle() {
                        @Override
                        public void close() {
                        }

                        @Override
                        public boolean isViewStale() {
                            return false;
                        }
                    };
                }
            };
            SharedDiscoveryHub hub = new SharedDiscoveryHub(d, false);
            ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, "wss://p.internal:9443", "p.internal");
            lRef.get().onProjection(cursor(AUTH_A, 1L), DiscoverySnapshot.activePrimaryOnly(b1, "az-a", true));

            final AtomicBoolean closeReturned = new AtomicBoolean(false);
            final AtomicBoolean replayedAfterClose = new AtomicBoolean(false);
            final CountDownLatch go = new CountDownLatch(1);
            Thread closer = new Thread(() -> {
                try {
                    go.await();
                } catch (InterruptedException ignored) {
                }
                hub.close();
                closeReturned.set(true);
            });
            Thread watcher = new Thread(() -> {
                try {
                    go.await();
                    ManagedDiscoveryClient.WatchHandle h = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                            if (closeReturned.get()) {
                                replayedAfterClose.set(true);
                            }
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                        }
                    });
                    h.close();
                } catch (IllegalStateException expected) {
                    // Closed hub rejected watch().
                } catch (InterruptedException ignored) {
                }
            });
            closer.start();
            watcher.start();
            go.countDown();
            closer.join(5_000L);
            watcher.join(5_000L);
            Assert.assertFalse("replayed onProjection after hub.close() returned on trial " + trial,
                    replayedAfterClose.get());
        }
    }

    /**
     * R1-C05 (L04): TopologyEndpointRouter.updateTopology() throws CONFLICTING_HISTORY on duplicate
     * cursor with different canonical topology, and throws TERM_REGRESSION / CONFLICTING_LEADER_IN_TERM
     * on forked lower-index cursors instead of silently ignoring them.
     */
    @Test
    public void testR1C05_TopologyEndpointRouterRejectsDuplicateConflictAndLowerIndexForks() {
        TopologyEndpointRouter router = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_ANY, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_PREFER, 1L);
        DiscoveryServer r1 = replica(NODE_R1, 1L, 1L, 9001, "r1.internal", "eu-west-1a", true);
        DiscoveryServer r2 = replica(NODE_R2, 1L, 1L, 9002, "r2.internal", "eu-west-1a", true);
        DiscoverySnapshot snap1 = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));
        DiscoverySnapshot snap2 = DiscoverySnapshot.noActive("none", Collections.singletonList(r2));

        ManagedCursor c10 = new ManagedCursor(AUTH_A, DB_A, 2L, 2L, 10L);
        Assert.assertTrue(router.updateTopology(c10, snap1));
        // Identical duplicate is benign -> false.
        Assert.assertFalse(router.updateTopology(c10, snap1));

        // Duplicate cursor with conflicting topology MUST throw CONFLICTING_HISTORY!
        try {
            router.updateTopology(c10, snap2);
            Assert.fail("expected CONFLICTING_HISTORY on duplicate cursor mismatch");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }

        // Valid historical prefix (idx=5, term=1 <= 2) is benign stale -> false.
        ManagedCursor validOlder = new ManagedCursor(AUTH_A, DB_A, 1L, 1L, 5L);
        Assert.assertFalse(router.updateTopology(validOlder, snap2));

        // Lower-index cursor with HIGHER term (idx=5, term=5 > 2) is a Raft fork -> MUST throw!
        ManagedCursor forkedTerm = new ManagedCursor(AUTH_A, DB_A, 5L, 1L, 5L);
        try {
            router.updateTopology(forkedTerm, snap2);
            Assert.fail("expected TERM_REGRESSION on lower-index higher-term fork");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }

        // Lower-index cursor in SAME term with different leader (idx=5, term=2, leader=99 != 2) -> MUST throw!
        ManagedCursor forkedLeader = new ManagedCursor(AUTH_A, DB_A, 2L, 99L, 5L);
        try {
            router.updateTopology(forkedLeader, snap2);
            Assert.fail("expected CONFLICTING_LEADER_IN_TERM on lower-index conflicting leader");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, e.getKind());
        }
    }

    /**
     * R1-C06 (L05a): Rejected watch attach or stream frames NEVER poison dynamic scope pins in
     * CoordinatorWatchStateMachine or CoordinatorDiscoveryClient.
     */
    @Test
    public void testR1C06_RejectedFramesDoNotPoisonDynamicScopePins() {
        // 1. CoordinatorWatchStateMachine: incoherent snapshot must not pin authority/cluster/ns.
        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(null, null, null, null, 30_000L);
        ManagedCursor preBindAuthB = new ManagedCursor(AUTH_B, null, 1L, 1L, 1L);
        DiscoveryServer badServer = replica(NODE_R1, 1L, 1L, 9001, "r1.internal", "az-a", true);
        try {
            sm.onSnapshot(preBindAuthB, DiscoverySnapshot.noActive("none", Collections.singletonList(badServer)), 1L);
            Assert.fail("expected DATABASE_MISMATCH for pre-bind cursor with non-empty servers");
        } catch (ManagedProtocolException expected) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_MISMATCH, expected.getKind());
        }
        Assert.assertNull("rejected frame must not pin authority_id", sm.pinnedAuthorityId());

        // Valid pre-bind NO_ACTIVE pins AUTH_A, leaves cluster & storage_namespace null.
        ManagedCursor preBindAuthA = new ManagedCursor(AUTH_A, null, 1L, 1L, 10L);
        sm.onSnapshot(preBindAuthA, DiscoverySnapshot.noActive("none"), 2L);
        Assert.assertEquals(AUTH_A, sm.pinnedAuthorityId());
        Assert.assertNull(sm.pinnedCluster());
        Assert.assertNull(sm.pinnedStorageNamespace());

        // Rejected regressed ACTIVE frame carrying wrong-cluster/NS_B MUST NOT poison cluster/ns pins!
        ManagedBinding badBinding = new ManagedBinding(
                new ManagedScope(AUTH_A, "wrong-cluster", NS_B),
                DB_A,
                new ManagedIntentRef("op-1", DIGEST),
                1L,
                new ManagedGrantRef("op-1", 1L, new ManagedIncarnation(NODE_P1, 1L)),
                1L,
                "wss://p.internal:9443",
                "p.internal"
        );
        try {
            sm.onSnapshot(cursor(AUTH_A, 5L), DiscoverySnapshot.activePrimaryOnly(badBinding, "az-a", true), 3L);
            Assert.fail("expected INDEX_REGRESSION");
        } catch (ManagedProtocolException expected) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, expected.getKind());
        }
        Assert.assertNull("rejected regressed frame must not pin cluster", sm.pinnedCluster());
        Assert.assertNull("rejected regressed frame must not pin storage_namespace", sm.pinnedStorageNamespace());

        // Subsequent valid ACTIVE frame with real cluster "prod" / NS_A succeeds cleanly!
        ManagedBinding goodBinding = makeBinding(NODE_P1, 1L, 1L, "wss://p.internal:9443", "p.internal");
        sm.onSnapshot(cursor(AUTH_A, 11L), DiscoverySnapshot.activePrimaryOnly(goodBinding, "az-a", true), 4L);
        Assert.assertEquals("prod", sm.pinnedCluster());
        Assert.assertEquals(NS_A, sm.pinnedStorageNamespace());
    }

    /**
     * R1-C07 & R1-C08 (L06a & L06b): Interrupted execute() + watch reconnectNeeded AND unsettled
     * multi-batch handler exception + reconnectNeeded drain KIND_BATCH cleanly and leak ZERO native memory.
     */
    @Test
    public void testR1C07C08_CleanupFailedConnectInterruptNeutralAndBatchDrainZeroLeak() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c07-c08").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 202L, "t")) {

                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer d2 = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";

                // Part A (L06a): Interrupt executing thread while watch invalidates server (reconnectNeeded=true).
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                    final Thread execThread = Thread.currentThread();
                    r1.setBeforeQueryReplyHook(() -> {
                        c5.setState(cursor(AUTH_A, 2L),
                                DiscoverySnapshot.noActive("none", Collections.singletonList(d2)));
                        try {
                            awaitTrue(qc::isReconnectNeededForTest, 2_000L);
                        } catch (InterruptedException ignored) {
                        }
                        execThread.interrupt();
                    });
                    try {
                        executeSingleLong(qc, "SELECT 1");
                    } catch (RuntimeException ignored) {
                        // Interrupted query reports error or throws.
                    } finally {
                        Thread.interrupted(); // clear restored interrupt flag for subsequent assertions
                        r1.setBeforeQueryReplyHook(null);
                    }
                    Assert.assertFalse("interrupt-neutral cleanup must not time out or leak", qc.wasLastCloseTimedOut());
                }

                // Part B (L06b): Two-batch server; handler throws on batch 0 after watch sets reconnectNeeded=true;
                // next execute() MUST drain queued batch 1 in milliseconds with zero timeout & zero leak!
                c5.setState(cursor(AUTH_A, 3L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));
                r1.setBatchCountPerQuery(2);
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                    try {
                        qc.execute("SELECT 1", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                c5.setState(cursor(AUTH_A, 4L),
                                        DiscoverySnapshot.noActive("none", Collections.singletonList(d2)));
                                try {
                                    awaitTrue(qc::isReconnectNeededForTest, 2_000L);
                                } catch (InterruptedException ignored) {
                                }
                                throw new RuntimeException("user handler boom");
                            }

                            @Override
                            public void onEnd(long totalRows) {
                            }

                            @Override
                            public void onError(byte status, String message) {
                            }
                        });
                        Assert.fail("expected RuntimeException from user handler");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("user handler boom", expected.getMessage());
                    }
                    // Give I/O thread a moment to queue batch 1 and park on pendingRelease.take().
                    Thread.sleep(50L);
                    long startNs = System.nanoTime();
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 2"));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                    Assert.assertFalse("batch-draining cleanup must not time out", qc.wasLastCloseTimedOut());
                    Assert.assertTrue("cleanup should finish promptly without 5s join stall, took " + elapsedMs + "ms",
                            elapsedMs < 2_500L);
                }
            }
        });
    }

    /**
     * Regression for close() racing an active execute() parked in onBatch(): close() must not
     * call takeEvent() or events.poll() while executing.get() is true (violating QwpSpscQueue
     * single-consumer invariants, stealing the I/O thread's shutdown sentinel, or clearing
     * consumerThread while execute() is parked in takeEvent()). Also verifies close() still
     * drains an unconsumed batch promptly after onBatch() throws and execute() unwinds.
     */
    @Test(timeout = 60_000)
    public void testCloseWhileExecuteInOnBatchDoesNotHangOrStealSentinel() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("close-while-execute").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal", "localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                    r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t")) {
                r1.setBatchCountPerQuery(3);
                String cfg = "wss::addr=127.0.0.1:" + r1.getPort() + ";tls_roots=" + caPath + ";target=replica;";

                // Part A: 15 iterations of close() while execute() is parked inside onBatch().
                for (int iter = 0; iter < 15; iter++) {
                    final CountDownLatch firstBatchSeen = new CountDownLatch(1);
                    final CountDownLatch executeReturned = new CountDownLatch(1);
                    final AtomicReference<String> errorMsg = new AtomicReference<>();
                    final AtomicBoolean endSeen = new AtomicBoolean();
                    final QwpQueryClient qc = QwpQueryClient.fromConfig(cfg);
                    qc.connect();
                    Thread queryThread = new Thread(() -> {
                        try {
                            qc.execute("SELECT 1", new QwpColumnBatchHandler() {
                                @Override
                                public void onBatch(QwpColumnBatch batch) {
                                    firstBatchSeen.countDown();
                                    try {
                                        Thread.sleep(60L);
                                    } catch (InterruptedException ie) {
                                        Thread.currentThread().interrupt();
                                    }
                                }

                                @Override
                                public void onEnd(long totalRows) {
                                    endSeen.set(true);
                                }

                                @Override
                                public void onError(byte status, String message) {
                                    errorMsg.set(message);
                                }
                            });
                        } finally {
                            executeReturned.countDown();
                        }
                    }, "qwp-close-while-exec-" + iter);
                    queryThread.setDaemon(true);
                    queryThread.start();

                    Assert.assertTrue("iter " + iter + ": first batch not received",
                            firstBatchSeen.await(5, TimeUnit.SECONDS));
                    qc.close();
                    Assert.assertTrue("iter " + iter + ": execute() hung after close()",
                            executeReturned.await(5, TimeUnit.SECONDS));
                    Assert.assertNotNull("iter " + iter + ": expected shutdown error", errorMsg.get());
                    Assert.assertFalse("iter " + iter + ": RESULT_END must not fire after close()", endSeen.get());
                    Assert.assertFalse("iter " + iter + ": close() must not time out", qc.wasLastCloseTimedOut());
                }

                // Part B: handler throws on batch 0, execute() unwinds while batch 1 is parked on
                // pendingRelease.take(); close() must still drain batch 1 promptly with zero leak.
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    try {
                        qc.execute("SELECT 1", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                throw new RuntimeException("boom-on-batch-0");
                            }

                            @Override
                            public void onEnd(long totalRows) {
                            }

                            @Override
                            public void onError(byte status, String message) {
                            }
                        });
                        Assert.fail("expected RuntimeException");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("boom-on-batch-0", expected.getMessage());
                    }
                    Thread.sleep(50L);
                    long startNs = System.nanoTime();
                    qc.close();
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                    Assert.assertFalse("close() after handler throw must not time out", qc.wasLastCloseTimedOut());
                    Assert.assertTrue("close() after handler throw stalled for " + elapsedMs + "ms", elapsedMs < 2_500L);
                }
            }
        });
    }

    /**
     * R1-C09 & R1-C10 (L07a/L07b): Post-query reconnectNeeded updates healthTracker.connectionLost(),
     * stale watch projection does not clear discoveryDegraded, and useSharedManagedDiscovery() after
     * a failed connect() closes previously owned discovery client without leaking.
     */
    @Test
    public void testR1C09C10_HealthTransitionsAndOwnedClientCleanupOnSwap() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c09-c10").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 202L, "t")) {
                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer d2 = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                    r1.setBeforeQueryReplyHook(() -> {
                        c5.setState(cursor(AUTH_A, 2L),
                                DiscoverySnapshot.noActive("none", Collections.singletonList(d2)));
                        try {
                            awaitTrue(qc::isReconnectNeededForTest, 2_000L);
                        } catch (InterruptedException ignored) {
                        }
                    });
                    Assert.assertEquals(101L, executeSingleLong(qc, "SELECT 1"));
                    r1.setBeforeQueryReplyHook(null);
                    // Post-query reconnectNeeded disconnected client -> health MUST NOT stay CONNECTED!
                    Assert.assertFalse(qc.isConnected());
                    Assert.assertNotEquals(ConnectionHealth.State.CONNECTED, qc.health().getState());
                }

                // L07b(b1): STALE_IGNORED watch projection MUST NOT clear health().isDiscoveryDegraded()!
                final AtomicReference<ManagedDiscoveryClient.WatchListener> capturedListener =
                        new AtomicReference<ManagedDiscoveryClient.WatchListener>();
                final ManagedCursor c2 = cursor(AUTH_A, 2L);
                final DiscoverySnapshot snap2 = DiscoverySnapshot.noActive("none", Collections.singletonList(d2));
                ManagedDiscoveryClient stubDiscovery = new ManagedDiscoveryClient() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public LookupResult lookupFresh(long timeoutMs) {
                        return LookupResult.ok(snap2, c2);
                    }

                    @Override
                    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                        capturedListener.set(listener);
                        return new WatchHandle() {
                            @Override
                            public void close() {
                            }

                            @Override
                            public boolean isViewStale() {
                                return false;
                            }
                        };
                    }
                };
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.useSharedManagedDiscovery(stubDiscovery);
                    qc.connect();
                    ManagedDiscoveryClient.WatchListener wl = capturedListener.get();
                    Assert.assertNotNull(wl);
                    wl.onViewStale(5_000L);
                    Assert.assertTrue("onViewStale must mark discoveryDegraded", qc.health().isDiscoveryDegraded());
                    // Deliver a stale/regressed cursor (index 1 < 2): MUST NOT clear discoveryDegraded!
                    wl.onProjection(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));
                    Assert.assertTrue("STALE_IGNORED watch projection must preserve discoveryDegraded",
                            qc.health().isDiscoveryDegraded());
                    // Deliver fresh duplicate at current cursor (index 2): MUST recover discoveryDegraded!
                    wl.onProjection(c2, snap2);
                    Assert.assertFalse("fresh projection at current cursor must clear discoveryDegraded",
                            qc.health().isDiscoveryDegraded());
                }

                // L07b(b2): failed connect() creates owned discovery client + live watch;
                // useSharedManagedDiscovery() MUST close the old owned client & watch!
                try (TestC5DiscoveryServer oldC5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A)) {
                    oldC5.setState(cursor(AUTH_A, 1L),
                            DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()));
                    String oldCfg = "wss::discovery=127.0.0.1:" + oldC5.getPort()
                            + ";discovery_tls_roots=" + caPath + ";target=replica;";
                    try (CoordinatorDiscoveryClient shared = ManagedDiscoveryClient.fromConfig(
                            "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";");
                         QwpQueryClient qc = QwpQueryClient.fromConfig(oldCfg).withDiscoveryLookupTimeout(2_000L)) {
                        try {
                            qc.connect();
                            Assert.fail("expected QwpNoEligibleServerException");
                        } catch (QwpNoEligibleServerException expected) {
                            // expected: owned discovery client & watch are now live on oldC5
                        }
                        awaitTrue(() -> oldC5.activeWatchCount() == 1, 3_000L);
                        qc.useSharedManagedDiscovery(shared);
                        awaitTrue(() -> oldC5.activeWatchCount() == 0, 3_000L);
                        qc.connect();
                        awaitTrue(() -> c5.activeWatchCount() == 1, 3_000L);
                        Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 2"));
                    }
                }
            }
        });
    }

    /**
     * R1-C11 (L07c-c1 & c2): QwpQueryClient.requestShutdown() and QuestDBImpl.close() immediately
     * abort threads blocked inside non-interruptible lookupFresh(5000), finishing well below the
     * timeout and releasing any SF slot lock before QuestDB.close() returns.
     */
    @Test
    public void testR1C11_ShutdownAbortsInFlightDiscoveryLookupPromptly() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c11").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            Path caPath = ca.writeCert(dir, "ca.pem");
            Path sfDir = dir.resolve("sf");
            Files.createDirectories(sfDir);

            // Use two dedicated blackhole servers so Part 1's watch + lookup dials cannot prematurely
            // satisfy Part 2's accept latch.
            final CountDownLatch part1AcceptedBoth = new CountDownLatch(2);
            final CountDownLatch part2AcceptedBoth = new CountDownLatch(2);
            final List<Socket> acceptedSockets = new CopyOnWriteArrayList<Socket>();
            try (ServerSocket blackhole1 = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
                 ServerSocket blackhole2 = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
                Thread acceptor1 = new Thread(() -> {
                    while (!blackhole1.isClosed()) {
                        try {
                            Socket s = blackhole1.accept();
                            acceptedSockets.add(s);
                            part1AcceptedBoth.countDown();
                        } catch (Exception ignored) {
                            break;
                        }
                    }
                }, "test-blackhole-acceptor-1");
                acceptor1.setDaemon(true);
                acceptor1.start();

                Thread acceptor2 = new Thread(() -> {
                    while (!blackhole2.isClosed()) {
                        try {
                            Socket s = blackhole2.accept();
                            acceptedSockets.add(s);
                            part2AcceptedBoth.countDown();
                        } catch (Exception ignored) {
                            break;
                        }
                    }
                }, "test-blackhole-acceptor-2");
                acceptor2.setDaemon(true);
                acceptor2.start();

                try {
                    // Part 1: QwpQueryClient.requestShutdown() aborts in-flight lookupFresh(5000) in < 1.5s.
                    String qcCfg = "wss::discovery=127.0.0.1:" + blackhole1.getLocalPort()
                            + ";discovery_tls_roots=" + caPath + ";";
                    try (QwpQueryClient qc = QwpQueryClient.fromConfig(qcCfg).withDiscoveryLookupTimeout(5_000L)) {
                        final AtomicReference<Throwable> connectErr = new AtomicReference<Throwable>();
                        Thread connector = new Thread(() -> {
                            try {
                                qc.connect();
                            } catch (Throwable t) {
                                connectErr.set(t);
                            }
                        });
                        connector.start();
                        Assert.assertTrue("blackhole1 should accept both watch and lookup dials",
                                part1AcceptedBoth.await(3, TimeUnit.SECONDS));
                        long t0 = System.nanoTime();
                        qc.requestShutdown();
                        connector.join(3_000L);
                        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                        Assert.assertFalse("connect thread must exit promptly on requestShutdown", connector.isAlive());
                        Assert.assertTrue("requestShutdown abort took too long: " + elapsedMs + "ms", elapsedMs < 1_500L);
                        Assert.assertNotNull(connectErr.get());
                    }

                    // Part 2: QuestDBImpl.close() aborts housekeeper SF recovery lookupFresh(5000) promptly
                    // and releases the SF slot flock BEFORE close() returns!
                    try (ClosedPort deadPort = new ClosedPort()) {
                        try (Sender seeder = Sender.fromConfig("ws::addr=" + deadPort.address()
                                + ";sf_dir=" + sfDir
                                + ";sender_id=default-0;initial_connect_retry=async;close_flush_timeout_millis=100;")) {
                            seeder.table("t").longColumn("v", 1L).atNow();
                            seeder.flush();
                        } catch (RuntimeException ignored) {
                            // close() flush timeout leaves stranded durable data in <sfDir>/default-0.
                        }
                    }
                    Path slot0 = sfDir.resolve("default-0");
                    String qdbCfg = "wss::discovery=127.0.0.1:" + blackhole2.getLocalPort()
                            + ";discovery_tls_roots=" + caPath
                            + ";sf_dir=" + sfDir
                            + ";sender_pool_min=0;query_pool_min=0;";
                    QuestDB db = QuestDB.connect(qdbCfg);
                    try {
                        Assert.assertTrue("blackhole2 must accept both hub watch and housekeeper recovery lookup",
                                part2AcceptedBoth.await(3, TimeUnit.SECONDS));
                        // Verify housekeeper actually holds the SF slot lock while blocked in lookupFresh(5000).
                        awaitTrue(() -> {
                            try (SlotLock probe = SlotLock.acquireLogical(slot0.toString())) {
                                return false;
                            } catch (SlotLockContentionException contended) {
                                return true;
                            }
                        }, 3_000L);
                    } finally {
                        long t0 = System.nanoTime();
                        db.close();
                        long closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                        Assert.assertTrue("QuestDB.close() must abort recovery lookup without 4s stall, took " + closeMs + "ms",
                                closeMs < 1_500L);
                    }
                    // Slot flock MUST already be released immediately after db.close() returns!
                    try (SlotLock reacquired = SlotLock.acquireLogical(slot0.toString())) {
                        Assert.assertNotNull(reacquired);
                    }
                } finally {
                    for (Socket s : acceptedSockets) {
                        try {
                            s.close();
                        } catch (Exception ignored) {
                        }
                    }
                }
            }
        });
    }

    /**
     * R1-C12 & R1-C13 (L08a & L08b):
     * - SERVER_INFO strict-zone mismatch throws QwpNoEligibleServerException (FailureClass.ROLE_REJECTED).
     * - HTTP 421 upgrade rejection triggers one-shot refreshDiscoveryTopologyForRead() and discovers new primary.
     */
    @Test
    public void testR1C12C13_StrictZoneExceptionClassAndHttp421TopologyRefresh() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c12-c13").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey n1Cert = ManagedTestPki.issueLeaf(ca, "n1", new String[]{"n1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey n2Cert = ManagedTestPki.issueLeaf(ca, "n2", new String[]{"n2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer wrongZoneServer = new TestManagedQwpQueryServer(
                         n1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "us-east-1b", 101L, "t");
                 TestManagedQwpQueryServer newPrimary = new TestManagedQwpQueryServer(
                         n2Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 202L, "t")) {

                // L08a: Coordinator advertises eu-west-1a, but server's SERVER_INFO advertises us-east-1b.
                DiscoveryServer dWrongZone = replica(NODE_R1, 1L, 1L, wrongZoneServer.getPort(), "n1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(dWrongZone)));
                String strictCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;zone=eu-west-1a;zone_policy=strict;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(strictCfg)) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpNoEligibleServerException");
                    } catch (QwpNoEligibleServerException expected) {
                        Assert.assertEquals(ConnectionHealth.FailureClass.ROLE_REJECTED,
                                qc.health().getLastFailure().getFailureClass());
                    }
                }

                // L08b: HTTP 421 upgrade rejection triggers one-shot refreshDiscoveryTopologyForRead()!
                wrongZoneServer.setRejectReadUpgrade421Role("REPLICA");
                ManagedBinding staleB = makeBinding(NODE_R1, 1L, 1L,
                        "wss://127.0.0.1:" + wrongZoneServer.getPort(), "n1.internal");
                ManagedBinding freshB = makeBinding(NODE_P1, 1L, 1L,
                        "wss://127.0.0.1:" + newPrimary.getPort(), "n2.internal");
                c5.setState(cursor(AUTH_A, 2L), DiscoverySnapshot.activePrimaryOnly(staleB, "eu-west-1a", true));
                int lookupsBefore = c5.lookupCount();
                final AtomicInteger step = new AtomicInteger();
                c5.setOnLookupHook(() -> {
                    if (step.incrementAndGet() >= 2) {
                        c5.setState(cursor(AUTH_A, 3L), DiscoverySnapshot.activePrimaryOnly(freshB, "eu-west-1a", true));
                    }
                });
                String primaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=primary;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(primaryCfg)) {
                    qc.connect();
                    Assert.assertEquals(202L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertTrue("HTTP 421 must trigger second lookupFresh()",
                            c5.lookupCount() - lookupsBefore >= 2);
                    Assert.assertEquals(NODE_P1, qc.getConnectedDiscoveryServer().nodeId());
                } finally {
                    c5.setOnLookupHook(null);
                }
            }
        });
    }

    /**
     * R1-C14 (L09): SenderPool growth (borrowSender) succeeds during a transient PEM rotation mismatch
     * on disk because SharedDiscoveryHub holds cached TlsMaterial and SenderPool skips disk PEM reload.
     */
    @Test
    public void testR1C14_SenderPoolGrowthSurvivesTransientPemRotationMismatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r1-c14").toPath();
            CertAndKey discCa = ManagedTestPki.createCa("disc-ca");
            CertAndKey discSrv = ManagedTestPki.issueLeaf(discCa, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey clientCert1 = ManagedTestPki.issueLeaf(discCa, "cli1", new String[]{"cli.internal"}, null, null);
            CertAndKey clientCert2 = ManagedTestPki.issueLeaf(discCa, "cli2", new String[]{"cli.internal"}, null, null);
            CertAndKey qdbCa = ManagedTestPki.createCa("qdb-ca");
            CertAndKey qdbSrv = ManagedTestPki.issueLeaf(qdbCa, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});

            Path discCaPath = discCa.writeCert(dir, "disc-ca.pem");
            Path clientCertPath = clientCert1.writeCert(dir, "client.pem");
            Path clientKeyPath = clientCert1.writeKey(dir, "client.key");
            Path qdbCaPath = qdbCa.writeCert(dir, "qdb-ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(discSrv, discCa, true, AUTH_A, "cli.internal");
                 TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                         qdbSrv, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 10L, "t")) {
                ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, "wss://127.0.0.1:" + p1.getPort(), "p1.internal");
                p1.setExpectedBinding(binding.base64UrlBinding());
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.activePrimaryOnly(binding, "eu-west-1a", true));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + discCaPath
                        + ";discovery_tls_cert=" + clientCertPath
                        + ";discovery_tls_key=" + clientKeyPath
                        + ";tls_roots=" + qdbCaPath
                        + ";sender_pool_min=1;sender_pool_max=2;query_pool_min=1;query_pool_max=2;";
                try (QuestDB db = QuestDB.connect(cfg)) {
                    // Simulate mid-rotation mismatch on disk (key replaced before cert).
                    clientCert2.writeKey(dir, "client.key");

                    // Borrow 2 concurrent senders (forcing pool growth to slot #2) during mid-rotation!
                    try (Sender s1 = db.borrowSender();
                         Sender s2 = db.borrowSender();
                         Query q1 = db.borrowQuery();
                         Query q2 = db.borrowQuery()) {
                        s1.table("t").longColumn("v", 1L).atNow();
                        s1.flush();
                        s2.table("t").longColumn("v", 2L).atNow();
                        s2.flush();
                        Assert.assertNotNull(q1);
                        Assert.assertNotNull(q2);
                    }
                }
            }
        });
    }

    /**
     * R1-C15 (L10) & R1-M02 (L12):
     * - ConfigErrorText catches swallowed discovery_tls_key= and redacts it in freeText().
     * - DiscoveryConnectConfig rejects swallowed token=/password=/discovery_tls_key= in discovery_tls_roots.
     * - Public 2-arg QwpQueryClient.validateConfig(ConfigView, boolean) matches 3-arg validateConfig
     *   and fromConfig identically (rejects duplicate discovery=, shadowed inline PEM, and throws
     *   ManagedDiscoveryConfigException on orphaned discovery_* keys).
     */
    @Test
    public void testR1C15M02_SecretRedactionAndValidateConfigParity() {
        // L10: ConfigErrorText catches discovery_tls_key=
        try {
            ConfigErrorText.checkSeparated("tls_roots", "/ca.pem discovery_tls_key=SUPER_SECRET_1");
            Assert.fail("expected IllegalArgumentException for swallowed discovery_tls_key");
        } catch (IllegalArgumentException e) {
            Assert.assertFalse("must not leak secret", e.getMessage().contains("SUPER_SECRET_1"));
            Assert.assertTrue(e.getMessage().contains("discovery_tls_key"));
        }
        String redacted = ConfigErrorText.freeText("alice discovery_tls_key=SUPER_SECRET_2");
        Assert.assertFalse("freeText must redact discovery_tls_key", redacted.contains("SUPER_SECRET_2"));

        // L10: discovery_tls_roots rejects swallowed token=/password= without leaking secret!
        String swallowedTok = "wss::discovery=coord:9093;discovery_tls_roots=/ca.pem token=SECRET_TOK_99;";
        try {
            QwpQueryClient.fromConfig(swallowedTok);
            Assert.fail("expected ManagedDiscoveryConfigException for swallowed token in discovery_tls_roots");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertFalse("must not leak token", e.getMessage().contains("SECRET_TOK_99"));
        }

        // L12: 2-arg QwpQueryClient.validateConfig(ConfigView, boolean) parity!
        ConfigString dupCs = ConfigString.parse("wss::discovery=c1:9093;discovery=c2:9093;");
        try {
            QwpQueryClient.validateConfig(new ConfigView(dupCs), true);
            Assert.fail("2-arg validateConfig must reject duplicate discovery= key");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ManagedDiscoveryConfigException.ErrorKind.DUPLICATE_KEY, e.getErrorKind());
        }

        ConfigString pemCs = ConfigString.parse("wss::discovery=c1:9093;tls_roots=-----BEGIN CERTIFICATE-----;tls_roots=/ca.pem;");
        try {
            QwpQueryClient.validateConfig(new ConfigView(pemCs), true);
            Assert.fail("2-arg validateConfig must reject shadowed inline PEM in tls_roots");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ManagedDiscoveryConfigException.ErrorKind.INLINE_SECRET_FORBIDDEN, e.getErrorKind());
        }

        ConfigString orphanCs = ConfigString.parse("wss::addr=localhost:9000;discovery_cluster=prod;");
        try {
            QwpQueryClient.validateConfig(new ConfigView(orphanCs), true);
            Assert.fail("2-arg validateConfig must throw ManagedDiscoveryConfigException on orphaned discovery_cluster");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ManagedDiscoveryConfigException.ErrorKind.CONFLICTING_KEYS, e.getErrorKind());
        }
    }

    /**
     * R2-01, R2-02, R2-03:
     * - lookupFresh() advancing latestState does NOT suppress subsequent watch fan-out of
     *   intermediate or matching cursors to existing subscribers.
     * - underlyingWatch.isViewStale() during resnapshot without onViewStale() does NOT strand a
     *   late-attaching subscriber in lastDeliveredStale=true.
     * - SubscriberEntry forwards Raft history forks relative to afterCursor instead of dropping them.
     */
    @Test
    public void testR2_01_02_03_SharedDiscoveryHubLookupWatchInterleavingAndForkAndStaleOrder() {
        final AtomicReference<ManagedDiscoveryClient.WatchListener> hubListenerRef =
                new AtomicReference<ManagedDiscoveryClient.WatchListener>();
        final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookupRef =
                new AtomicReference<ManagedDiscoveryClient.LookupResult>();
        final AtomicBoolean underlyingResnapshotStale = new AtomicBoolean(false);

        ManagedDiscoveryClient stub = new ManagedDiscoveryClient() {
            @Override
            public void close() {
            }

            @Override
            public LookupResult lookupFresh(long timeoutMs) {
                return nextLookupRef.get();
            }

            @Override
            public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                hubListenerRef.set(listener);
                return new WatchHandle() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean isViewStale() {
                        return underlyingResnapshotStale.get();
                    }
                };
            }
        };

        ManagedCursor c1 = cursor(AUTH_A, 1L);
        ManagedCursor c2 = cursor(AUTH_A, 2L);
        ManagedCursor c3 = cursor(AUTH_A, 3L);
        DiscoverySnapshot s1 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R1, 1L, 1L, 10001, "r1.internal", "eu-west-1a", true)));
        DiscoverySnapshot s2 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R2, 1L, 1L, 10002, "r2.internal", "eu-west-1a", true)));
        DiscoverySnapshot s3 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R3, 1L, 1L, 10003, "r3.internal", "eu-west-1a", true)));

        try (SharedDiscoveryHub hub = new SharedDiscoveryHub(stub, false)) {
            ManagedDiscoveryClient.WatchListener hubListener = hubListenerRef.get();
            Assert.assertNotNull(hubListener);

            // R2-01: Existing subscriber gets C1; lookupFresh() jumps latestState to C3;
            // watch then delivers C2 and C3 -> existing subscriber MUST receive both C2 and C3!
            final List<Long> sub1Indices = new ArrayList<Long>();
            ManagedDiscoveryClient.WatchHandle h1 = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    sub1Indices.add(cursor.index());
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                }
            });
            hubListener.onProjection(c1, s1);
            Assert.assertEquals(Collections.singletonList(1L), sub1Indices);

            nextLookupRef.set(ManagedDiscoveryClient.LookupResult.ok(s3, c3));
            Assert.assertTrue(hub.sharedClient().lookupFresh(500L).isOk());

            hubListener.onProjection(c2, s2);
            hubListener.onProjection(c3, s3);
            Assert.assertEquals("watch fan-out must deliver C2 and C3 despite prior lookupFresh(C3)",
                    Arrays.asList(1L, 2L, 3L), sub1Indices);
            h1.close();

            // R2-02: underlyingWatch.isViewStale() == true without onViewStale() callback (resnapshot)
            // must NOT mark late subscriber stale (otherwise reconnect at C3 won't recover it).
            underlyingResnapshotStale.set(true);
            final AtomicInteger lateStaleCount = new AtomicInteger();
            ManagedDiscoveryClient.WatchHandle h2 = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    lateStaleCount.incrementAndGet();
                }
            });
            Assert.assertEquals("resnapshot isViewStale without hub viewStale must not fire onViewStale",
                    0, lateStaleCount.get());
            h2.close();
            underlyingResnapshotStale.set(false);

            // R2-03: Subscriber with afterCursor at term=5, index=10 MUST receive a Raft history fork
            // (term=4, index=11) instead of silently dropping it via isStrictlyOlderThan().
            ManagedCursor afterHighTerm = new ManagedCursor(AUTH_A, DB_A, 5L, 1L, 10L);
            ManagedCursor forkedLowerTerm = new ManagedCursor(AUTH_A, DB_A, 4L, 1L, 11L);
            final List<ManagedCursor> forkReceived = new ArrayList<ManagedCursor>();
            ManagedDiscoveryClient.WatchHandle h3 = hub.sharedClient().watch(
                    afterHighTerm,
                    new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            forkReceived.add(cursor);
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                        }
                    }
            );
            // Initial replay of C3 (term=1, idx=3) relative to afterHighTerm (term=5, idx=10) is
            // itself a TERM_REGRESSION fork -> delivered; forwarding forkedLowerTerm (term=4, idx=11)
            // must ALSO be delivered!
            forkReceived.clear();
            hubListener.onProjection(forkedLowerTerm, s2);
            Assert.assertEquals("Raft history fork relative to afterCursor must be forwarded",
                    Collections.singletonList(forkedLowerTerm), forkReceived);
            h3.close();
        }
    }

    /**
     * R2-05 & R2-06:
     * - QwpQueryClient.close() after a multi-batch onBatch() exception drains queued batches promptly
     *   without 5s stall or leak, and sets shutdown so subsequent connect fails cleanly.
     * - Static zone= rejects swallowed secrets (token=/discovery_tls_key=); programmatic withZone()
     *   redacts secrets in QwpNoEligibleServerException; overlong scheme is redacted in fromConfigView;
     *   null ConfigString with valid ConfigView does not throw NPE.
     */
    @Test
    public void testR2_05_06_CloseDrainsBatchesAndZoneSchemeNullCsSecurityGuards() throws Exception {
        // R2-06(a): Static zone= rejects swallowed secrets without echoing them.
        try {
            QwpQueryClient.fromConfig("ws::addr=localhost:9000;zone=eu-west-1a token=SECRET_ZONE_1;");
            Assert.fail("expected IllegalArgumentException for swallowed token in zone=");
        } catch (IllegalArgumentException e) {
            Assert.assertFalse("must not leak secret", e.getMessage().contains("SECRET_ZONE_1"));
        }

        // R2-06(b): Overlong scheme in fromConfigView(..., false) is redacted like parse().
        StringBuilder longScheme = new StringBuilder();
        for (int i = 0; i < 80; i++) {
            longScheme.append('s');
        }
        ConfigString longSchemeCs = ConfigString.parse(longScheme + "::discovery=coord:9093;");
        try {
            DiscoveryConnectConfig.fromConfigView(longSchemeCs, new ConfigView(longSchemeCs), false);
            Assert.fail("expected ManagedDiscoveryConfigException");
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals(ManagedDiscoveryConfigException.ErrorKind.UNSUPPORTED_SCHEME, e.getErrorKind());
            Assert.assertNull("overlong scheme must not be echoed in detailKey", e.getDetailKey());
            Assert.assertFalse("overlong scheme must not be echoed in message", e.getMessage().contains(longScheme.toString()));
        }

        // R2-06(c): (null, view, true) does NOT throw NullPointerException.
        ConfigString validDiscCs = ConfigString.parse("wss::discovery=coord:9093;");
        QwpQueryClient.validateConfig(null, new ConfigView(validDiscCs), true);
        Assert.assertNotNull(DiscoveryConnectConfig.fromConfigView(null, new ConfigView(validDiscCs), true));

        // R2-05 & R2-06(d): Multi-batch onBatch() exception followed immediately by close() drains
        // cleanly without 5s join timeout or leak; programmatic withZone() redacts secrets in
        // QwpNoEligibleServerException message.
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r2-05-06").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t")) {
                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));
                r1.setBatchCountPerQuery(2);

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";
                QwpQueryClient qc = QwpQueryClient.fromConfig(cfg);
                try {
                    qc.connect();
                    try {
                        qc.execute("SELECT 1", new QwpColumnBatchHandler() {
                            @Override
                            public void onBatch(QwpColumnBatch batch) {
                                throw new RuntimeException("abort on batch 0");
                            }

                            @Override
                            public void onEnd(long totalRows) {
                            }

                            @Override
                            public void onError(byte status, String message) {
                            }
                        });
                        Assert.fail("expected RuntimeException");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals("abort on batch 0", expected.getMessage());
                    }
                    Thread.sleep(50L);
                } finally {
                    long t0 = System.nanoTime();
                    qc.close();
                    long closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    Assert.assertFalse("close() must drain queued batches without timing out", qc.wasLastCloseTimedOut());
                    Assert.assertTrue("close() must finish promptly, took " + closeMs + "ms", closeMs < 1_500L);
                }

                // Programmatic withZone() secret redaction in QwpNoEligibleServerException
                try (QwpQueryClient secretZoneQc = QwpQueryClient.fromConfig(cfg)
                        .withZone("us-east-1a token=PROGRAMMATIC_SECRET_99")
                        .withZonePolicy("strict")) {
                    try {
                        secretZoneQc.connect();
                        Assert.fail("expected QwpNoEligibleServerException");
                    } catch (QwpNoEligibleServerException expected) {
                        Assert.assertFalse("QwpNoEligibleServerException message must redact secret",
                                expected.getMessage().contains("PROGRAMMATIC_SECRET_99"));
                    }
                }
            }
        });
    }

    /**
     * R3-02: SharedDiscoveryHub stale recovery must clear lastDeliveredStale for both:
     * (a) late subscribers at latestState (advanced by lookupFresh() ahead of lastWatchFannedState),
     *     even across intermediate watch catch-up cursors (C2 < C3), and
     * (b) subscribers registered with afterCursor == recovery cursor.
     */
    @Test
    public void testR3_02_SharedDiscoveryHubStaleRecoveryAfterLookupFreshAndAfterCursor() {
        final AtomicReference<ManagedDiscoveryClient.WatchListener> hubListenerRef =
                new AtomicReference<ManagedDiscoveryClient.WatchListener>();
        final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookupRef =
                new AtomicReference<ManagedDiscoveryClient.LookupResult>();

        ManagedDiscoveryClient stub = new ManagedDiscoveryClient() {
            @Override
            public void close() {
            }

            @Override
            public LookupResult lookupFresh(long timeoutMs) {
                return nextLookupRef.get();
            }

            @Override
            public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                hubListenerRef.set(listener);
                return new WatchHandle() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean isViewStale() {
                        return false;
                    }
                };
            }
        };

        ManagedCursor c1 = cursor(AUTH_A, 1L);
        ManagedCursor c2 = cursor(AUTH_A, 2L);
        ManagedCursor c3 = cursor(AUTH_A, 3L);
        DiscoverySnapshot s1 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R1, 1L, 1L, 10001, "r1.internal", "eu-west-1a", true)));
        DiscoverySnapshot s2 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R2, 1L, 1L, 10002, "r2.internal", "eu-west-1a", true)));
        DiscoverySnapshot s3 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R3, 1L, 1L, 10003, "r3.internal", "eu-west-1a", true)));

        try (SharedDiscoveryHub hub = new SharedDiscoveryHub(stub, false)) {
            ManagedDiscoveryClient.WatchListener hubListener = hubListenerRef.get();
            Assert.assertNotNull(hubListener);

            // Watch delivers C1, then goes stale.
            hubListener.onProjection(c1, s1);
            hubListener.onViewStale(5_000L);

            // Another caller's lookupFresh() jumps latestState to C3 while lastWatchFannedState stays C1.
            nextLookupRef.set(ManagedDiscoveryClient.LookupResult.ok(s3, c3));
            Assert.assertTrue(hub.sharedClient().lookupFresh(500L).isOk());

            // Late subscriber W2 attaches: initial replay delivers C3 then onViewStale -> lastDeliveredStale=true.
            final List<Long> w2Projections = new ArrayList<Long>();
            final AtomicInteger w2Stales = new AtomicInteger();
            ManagedDiscoveryClient.WatchHandle h2 = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    w2Projections.add(cursor.index());
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    w2Stales.incrementAndGet();
                }
            });
            Assert.assertEquals(Collections.singletonList(3L), w2Projections);
            Assert.assertEquals(1, w2Stales.get());

            // Watch delivers intermediate C2 (C1 < C2 < C3) then catches up to C3:
            // W2 ignores C2, hub keeps viewStale=true until C3 arrives (verified via probe wMid),
            // and on C3 W2 MUST receive recovery onProjection(C3) clearing lastDeliveredStale=false!
            hubListener.onProjection(c2, s2);
            Assert.assertEquals(Collections.singletonList(3L), w2Projections);
            final AtomicInteger wMidStales = new AtomicInteger();
            ManagedDiscoveryClient.WatchHandle hMid = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    wMidStales.incrementAndGet();
                }
            });
            Assert.assertEquals("hub viewStale must remain true across intermediate catch-up C2 < C3",
                    1, wMidStales.get());
            hMid.close();

            hubListener.onProjection(c3, s3);
            Assert.assertEquals("late subscriber at C3 must receive stale-recovery projection",
                    Arrays.asList(3L, 3L), w2Projections);

            // Second outage MUST fire onViewStale on W2 (proving lastDeliveredStale was reset to false).
            hubListener.onViewStale(6_000L);
            Assert.assertEquals("second onViewStale must not be suppressed on W2", 2, w2Stales.get());
            h2.close();

            // Subscriber W3 with afterCursor == C3 attaches during active staleness, then watch recovers at C3.
            final List<Long> w3Projections = new ArrayList<Long>();
            final AtomicInteger w3Stales = new AtomicInteger();
            ManagedDiscoveryClient.WatchHandle h3 = hub.sharedClient().watch(c3, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    w3Projections.add(cursor.index());
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    w3Stales.incrementAndGet();
                }
            });
            Assert.assertTrue("afterCursor=C3 suppresses initial non-recovery duplicate", w3Projections.isEmpty());
            Assert.assertEquals(1, w3Stales.get());

            hubListener.onProjection(c3, s3);
            Assert.assertEquals("afterCursor=C3 subscriber must receive stale-recovery projection",
                    Collections.singletonList(3L), w3Projections);

            // Third outage must fire onViewStale again on W3 (lastDeliveredStale was cleared).
            hubListener.onViewStale(7_000L);
            Assert.assertEquals(2, w3Stales.get());
            h3.close();
        }
    }

    /**
     * R3-01, R3-03, R3-04 & R3-M01:
     * - R3-01: Concurrent close() vs connect()/spawnIoThread() never double-frees, UAFs, leaks, or throws NPE.
     * - R3-03: connectWalkDiscovery() fails fast with IllegalStateException on requestShutdown() instead of
     *   swallowing it as per-endpoint TRANSPORT_ERROR.
     * - R3-04: useSharedManagedDiscovery() and pre-connect withZonePolicy()/withTarget() after a failed
     *   connect() reset topologyRouter so authority/index/zone changes take effect cleanly.
     * - R3-M01: DiscoveryConnectConfig.fromConfigView(null, null, true) throws IllegalArgumentException.
     */
    @Test
    public void testR3_01_03_04_CloseRaceShutdownFastAbortRouterResetAndNullView() throws Exception {
        // R3-M01: null ConfigView throws IllegalArgumentException, not raw NPE.
        try {
            DiscoveryConnectConfig.fromConfigView(null, null, true);
            Assert.fail("expected IllegalArgumentException for null view");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("view"));
        }

        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r3-fixes").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer oldC5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_B);
                 TestC5DiscoveryServer newC5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 303L, "t")) {
                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                oldC5.setState(cursor(AUTH_B, 10L),
                        DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()));
                newC5.setState(cursor(AUTH_A, 1L),
                        DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));

                // R3-04 & R4-01: Test each pre-connect router reset independently after a failed connect():
                // (a) useSharedManagedDiscovery() alone (AUTH_B@10 -> AUTH_A@1) + stale old-watch callback fenced
                String oldCfg = "wss::discovery=127.0.0.1:" + oldC5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";
                final AtomicReference<ManagedDiscoveryClient.WatchListener> detachedListenerRef =
                        new AtomicReference<ManagedDiscoveryClient.WatchListener>();
                ManagedDiscoveryClient stubOldAuthB = new ManagedDiscoveryClient() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public LookupResult lookupFresh(long timeoutMs) {
                        return LookupResult.ok(
                                DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()),
                                cursor(AUTH_B, 10L)
                        );
                    }

                    @Override
                    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                        detachedListenerRef.set(listener);
                        return new WatchHandle() {
                            @Override
                            public void close() {
                            }

                            @Override
                            public boolean isViewStale() {
                                return false;
                            }
                        };
                    }
                };
                try (CoordinatorDiscoveryClient sharedNew = ManagedDiscoveryClient.fromConfig(
                        "wss::discovery=127.0.0.1:" + newC5.getPort() + ";discovery_tls_roots=" + caPath + ";");
                     QwpQueryClient qc = QwpQueryClient.fromConfig(oldCfg)) {
                    qc.useSharedManagedDiscovery(stubOldAuthB);
                    try {
                        qc.connect();
                        Assert.fail("expected QwpNoEligibleServerException on AUTH_B");
                    } catch (QwpNoEligibleServerException expected) {
                        // expected
                    }
                    qc.useSharedManagedDiscovery(sharedNew);
                    // Fire a late projection and onViewStale from the detached old watch AFTER swap:
                    // must NOT throw NPE, must NOT poison the new router, and must NOT degrade health!
                    ManagedDiscoveryClient.WatchListener detached = detachedListenerRef.get();
                    Assert.assertNotNull(detached);
                    detached.onProjection(cursor(AUTH_B, 11L),
                            DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()));
                    detached.onViewStale(9_000L);
                    Assert.assertFalse("detached watch onViewStale must be ignored", qc.health().isDiscoveryDegraded());
                    qc.connect();
                    // Also fire detached projections AFTER second connect() (both cross-authority AUTH_B
                    // and same-authority AUTH_A@12 with empty servers): must not poison new AUTH_A router
                    // or latch reconnectNeeded!
                    detached.onProjection(cursor(AUTH_B, 12L),
                            DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()));
                    detached.onProjection(cursor(AUTH_A, 12L),
                            DiscoverySnapshot.noActive("none", Collections.<DiscoveryServer>emptyList()));
                    detached.onViewStale(9_500L);
                    Assert.assertFalse("detached watch must stay fenced after re-connect", qc.health().isDiscoveryDegraded());
                    Assert.assertFalse("detached same-authority watch must not latch reconnectNeeded",
                            qc.isReconnectNeededForTest());
                    Assert.assertEquals(303L, executeSingleLong(qc, "SELECT 1"));
                }

                // (b) withTarget() alone after failed connect() (target=primary -> target=replica)
                String targetCfg = "wss::discovery=127.0.0.1:" + newC5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=primary;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(targetCfg)) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpRoleMismatchException for target=primary");
                    } catch (RuntimeException expected) {
                        // expected
                    }
                    qc.withTarget("replica");
                    qc.connect();
                    Assert.assertEquals(303L, executeSingleLong(qc, "SELECT 1"));
                }

                // (c) withZone() alone after failed connect() (strict wrong zone -> matching eu-west-1a)
                String strictWrongZoneCfg = "wss::discovery=127.0.0.1:" + newC5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";target=replica;zone=us-east-1a;zone_policy=strict;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(strictWrongZoneCfg)) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpNoEligibleServerException for strict us-east-1a");
                    } catch (QwpNoEligibleServerException expected) {
                        // expected
                    }
                    qc.withZone("eu-west-1a");
                    qc.connect();
                    Assert.assertEquals(303L, executeSingleLong(qc, "SELECT 1"));
                }

                // (d) withZonePolicy() alone after failed connect() (strict -> prefer)
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(strictWrongZoneCfg)) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpNoEligibleServerException for strict policy");
                    } catch (QwpNoEligibleServerException expected) {
                        // expected
                    }
                    qc.withZonePolicy("prefer");
                    qc.connect();
                    Assert.assertEquals(303L, executeSingleLong(qc, "SELECT 1"));
                }

                // R3-03: requestShutdown() mid-walk (during attempt 1) aborts before attempt 2 with
                // IllegalStateException instead of swallowing it as TRANSPORT_ERROR / HttpClientException.
                try (ServerSocket triggerSock = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
                     ServerSocket neverDialed = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
                    final AtomicReference<QwpQueryClient> shutdownTarget = new AtomicReference<QwpQueryClient>();
                    final AtomicInteger dialedSecond = new AtomicInteger();
                    Thread triggerAcceptor = new Thread(() -> {
                        try (Socket s = triggerSock.accept()) {
                            QwpQueryClient target = shutdownTarget.get();
                            if (target != null) {
                                target.requestShutdown();
                            }
                        } catch (Exception ignored) {
                        }
                    }, "test-r3-03-trigger");
                    triggerAcceptor.setDaemon(true);
                    triggerAcceptor.start();
                    Thread secondAcceptor = new Thread(() -> {
                        try (Socket s = neverDialed.accept()) {
                            dialedSecond.incrementAndGet();
                        } catch (Exception ignored) {
                        }
                    }, "test-r3-03-second");
                    secondAcceptor.setDaemon(true);
                    secondAcceptor.start();

                    // Put triggerSock as primary (readReady=true) and neverDialed as replica (readReady=false)
                    // with target=any so triggerSock is deterministically attempted first.
                    DiscoveryServer firstSrv = replica(NODE_R1, 1L, 1L, triggerSock.getLocalPort(), "r1.internal", "eu-west-1a", true);
                    DiscoveryServer secondSrv = replica(NODE_R2, 1L, 1L, neverDialed.getLocalPort(), "r2.internal", "eu-west-1a", false);
                    newC5.setState(cursor(AUTH_A, 2L), DiscoverySnapshot.noActive("none", Arrays.asList(firstSrv, secondSrv)));
                    String newCfg = "wss::discovery=127.0.0.1:" + newC5.getPort()
                            + ";discovery_tls_roots=" + caPath + ";target=replica;";
                    try (QwpQueryClient qc = QwpQueryClient.fromConfig(newCfg)) {
                        shutdownTarget.set(qc);
                        try {
                            qc.connect();
                            Assert.fail("expected IllegalStateException on mid-walk shutdown");
                        } catch (IllegalStateException expected) {
                            Assert.assertEquals("QwpQueryClient is closed", expected.getMessage());
                        }
                        Assert.assertEquals("second endpoint must never be dialed after shutdown", 0, dialedSecond.get());
                    }
                    triggerAcceptor.join(2_000L);
                    neverDialed.close();
                    secondAcceptor.join(2_000L);
                }
                String newCfg = "wss::discovery=127.0.0.1:" + newC5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";

                // R3-01: Concurrent close() vs connect()/spawnIoThread() stress loop -> zero leaks/UAF/double-free/NPE.
                newC5.setState(cursor(AUTH_A, 3L),
                        DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));
                try (CoordinatorDiscoveryClient sharedLive = ManagedDiscoveryClient.fromConfig(
                        "wss::discovery=127.0.0.1:" + newC5.getPort() + ";discovery_tls_roots=" + caPath + ";")) {
                    for (int iter = 0; iter < 15; iter++) {
                        final QwpQueryClient qc = QwpQueryClient.fromConfig(newCfg);
                        qc.useSharedManagedDiscovery(sharedLive);
                        final AtomicReference<Throwable> closerErr = new AtomicReference<Throwable>();
                        final CountDownLatch go = new CountDownLatch(1);
                        final int sleepMs = iter % 4;
                        Thread closer = new Thread(() -> {
                            try {
                                go.await();
                                Thread.sleep(sleepMs);
                                qc.close();
                            } catch (Throwable t) {
                                closerErr.set(t);
                            }
                        });
                        closer.start();
                        try {
                            go.countDown();
                            qc.connect();
                        } catch (RuntimeException e) {
                            // Expected IllegalStateException/HttpClientException when close() wins the race,
                            // but NEVER a NullPointerException (directly or wrapped as cause)!
                            for (Throwable cur = e; cur != null; cur = cur.getCause()) {
                                if (cur instanceof NullPointerException) {
                                    throw e;
                                }
                            }
                        } finally {
                            closer.join(5_000L);
                            Assert.assertFalse("closer thread must finish", closer.isAlive());
                            Assert.assertNull("close() must never throw NPE or Error", closerErr.get());
                            qc.close();
                        }
                    }
                }
            }
        });
    }

    /**
     * R5-01 & R5-02:
     * - R5-01: Under failover=off (or failover_max_attempts=1), a latched terminal transport failure
     *   in sticky FAILED health state must NOT be erased/revived by a subsequent watch invalidation.
     * - R5-02: SharedDiscoveryHub.SubscriberEntry must NOT overwrite lastDeliveredCursor/Snapshot/Stale
     *   when forwarding a conflicting-topology or Raft-fork projection relative to lastDeliveredCursor.
     */
    @Test
    public void testR5_01_02_FailoverOffNoRevivalAndHubForkPreservesSubscriberBaseline() throws Exception {
        // R5-02: Conflicting projection relative to subscriber's lastDeliveredCursor must NOT poison
        // lastDeliveredCursor / lastDeliveredSnapshot / lastDeliveredStale.
        final AtomicReference<ManagedDiscoveryClient.WatchListener> hubListenerRef =
                new AtomicReference<ManagedDiscoveryClient.WatchListener>();
        final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookupRef =
                new AtomicReference<ManagedDiscoveryClient.LookupResult>();
        ManagedDiscoveryClient stub = new ManagedDiscoveryClient() {
            @Override
            public void close() {
            }

            @Override
            public LookupResult lookupFresh(long timeoutMs) {
                return nextLookupRef.get();
            }

            @Override
            public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                hubListenerRef.set(listener);
                return new WatchHandle() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public boolean isViewStale() {
                        return false;
                    }
                };
            }
        };

        ManagedCursor c1 = new ManagedCursor(AUTH_A, DB_A, 1L, 1L, 10L);
        ManagedCursor cFork = new ManagedCursor(AUTH_A, DB_A, 1L, 9L, 10L); // conflicting leader at same term+index
        ManagedCursor c3 = new ManagedCursor(AUTH_A, DB_A, 2L, 2L, 20L);
        DiscoverySnapshot s1 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R1, 1L, 1L, 10001, "r1.internal", "eu-west-1a", true)));
        DiscoverySnapshot sFork = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R2, 1L, 1L, 10002, "r2.internal", "eu-west-1a", true)));
        DiscoverySnapshot s3 = DiscoverySnapshot.noActive("none", Collections.singletonList(
                replica(NODE_R3, 1L, 1L, 10003, "r3.internal", "eu-west-1a", true)));

        try (SharedDiscoveryHub hub = new SharedDiscoveryHub(stub, false)) {
            ManagedDiscoveryClient.WatchListener hubListener = hubListenerRef.get();
            Assert.assertNotNull(hubListener);

            // lookupFresh #1 installs C1 into latestState (lastWatchFannedState is still null).
            nextLookupRef.set(ManagedDiscoveryClient.LookupResult.ok(s1, c1));
            Assert.assertTrue(hub.sharedClient().lookupFresh(500L).isOk());

            final List<ManagedCursor> received = new ArrayList<ManagedCursor>();
            ManagedDiscoveryClient.WatchHandle h = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    received.add(cursor);
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }

                @Override
                public void onViewStale(long silenceMillis) {
                }
            });
            Assert.assertEquals(Collections.singletonList(c1), received);

            // lookupFresh #2 jumps latestState to C3 (term=2, idx=20).
            nextLookupRef.set(ManagedDiscoveryClient.LookupResult.ok(s3, c3));
            Assert.assertTrue(hub.sharedClient().lookupFresh(500L).isOk());

            // Watch delivers conflicting cFork (term=1, leader=9, idx=10) while latestState is C3:
            // subscriber receives cFork once (forwarded to fencer/router), AND its baseline MUST remain C1
            // so repeated conflicting projections are STILL forwarded as forks!
            received.clear();
            hubListener.onProjection(cFork, sFork);
            Assert.assertEquals("fork must be forwarded to subscriber", Collections.singletonList(cFork), received);

            received.clear();
            hubListener.onProjection(c1, sFork);
            Assert.assertEquals("conflicting snapshot at c1 must be forwarded", Collections.singletonList(c1), received);
            received.clear();
            hubListener.onProjection(c1, sFork);
            Assert.assertEquals("repeated conflicting snapshot at c1 must NOT be suppressed as benign duplicate",
                    Collections.singletonList(c1), received);
            h.close();
        }

        // R5-01: Under failover=off, transport failure enters sticky FAILED and latches TerminalFailure;
        // subsequent watch removal of dead R1 must NOT erase the latched failure or revive the client!
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("r5-01").toPath();
            CertAndKey ca = ManagedTestPki.createCa("ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_A);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 202L, "t")) {
                DiscoveryServer d1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer d2 = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_A, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(d1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;failover=off;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                    Assert.assertEquals(101L, executeSingleLong(qc, "SELECT 1"));

                    // Kill R1 so query #2 hits a terminal transport failure under failover=off.
                    r1.close();
                    try {
                        executeSingleLong(qc, "SELECT 2");
                        Assert.fail("expected transport failure on closed R1");
                    } catch (RuntimeException expected) {
                        // expected
                    }
                    Assert.assertEquals(ConnectionHealth.State.FAILED, qc.health().getState());

                    // Coordinator removes dead R1 and advertises R2 -> watch sets reconnectNeeded=true.
                    c5.setState(cursor(AUTH_A, 2L), DiscoverySnapshot.noActive("none", Collections.singletonList(d2)));
                    awaitTrue(qc::isReconnectNeededForTest, 3_000L);

                    // Query #3 MUST still report the latched terminal failure (NOT reconnect to R2 while FAILED!).
                    try {
                        executeSingleLong(qc, "SELECT 3");
                        Assert.fail("failover=off client in sticky FAILED state must NOT reconnect to R2");
                    } catch (RuntimeException expected) {
                        Assert.assertEquals(ConnectionHealth.State.FAILED, qc.health().getState());
                    }
                }
            }
        });
    }

    private static void awaitTrue(Check cond, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (cond.eval()) {
                return;
            }
            Thread.sleep(10L);
        }
        Assert.fail("condition not met within " + timeoutMs + " ms");
    }

    private static ManagedCursor cursor(String authId, long index) {
        return new ManagedCursor(authId, DB_A, 1L, 1L, index);
    }

    private static long executeSingleLong(QwpQueryClient client, String sql) {
        final AtomicLong value = new AtomicLong(-1L);
        final AtomicReference<String> error = new AtomicReference<String>();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                if (batch.getRowCount() > 0) {
                    value.set(batch.getLongValue(0, 0));
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                error.set(message);
            }
        });
        if (error.get() != null) {
            throw new RuntimeException("query error: " + error.get());
        }
        return value.get();
    }

    private static ManagedBinding makeBinding(String nodeId, long gen, long rev, String origin, String tlsId) {
        return new ManagedBinding(
                new ManagedScope(AUTH_A, "prod", NS_A),
                DB_A,
                new ManagedIntentRef("op-1", DIGEST),
                1L,
                new ManagedGrantRef("op-1", 1L, new ManagedIncarnation(nodeId, gen)),
                rev,
                origin,
                tlsId
        );
    }

    private static DiscoveryServer replica(
            String nodeId,
            long gen,
            long rev,
            int port,
            String tlsIdentity,
            String zone,
            boolean readReady
    ) {
        return new DiscoveryServer(
                nodeId, gen, rev, DiscoveryServerRole.REPLICA,
                "wss://127.0.0.1:" + port, tlsIdentity, zone, readReady
        );
    }

    @FunctionalInterface
    private interface Check {
        boolean eval();
    }
}
