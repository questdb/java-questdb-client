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

import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.test.tools.TestUtils;
import io.questdb.client.test.tools.TestWebSocketClient;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.SSLContext;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class QwpManagedSenderTest {

    private static final String AUTH_ID = "01960000-0000-7000-8000-000000000001";
    private static final String DB_ID = "01960000-0000-7000-8000-000000000002";
    private static final String DIGEST_AA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String DIGEST_BB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private static final String GRANT_OP = "01960000-0000-7000-8000-000000000004";
    private static final String INTENT_OP = "01960000-0000-7000-8000-000000000003";
    private static final DefaultHttpClientConfiguration MANAGED_HTTP_CFG = new DefaultHttpClientConfiguration() {
        @Override
        public int getInitialRequestBufferSize() {
            return 16_384;
        }

        @Override
        public int getResponseBufferSize() {
            return 16_384;
        }
    };
    private static final String NODE_A = "01960000-0000-7000-8000-000000000010";
    private static final String NODE_B = "01960000-0000-7000-8000-000000000020";
    private static final ManagedScope SCOPE = new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA);

    @Test
    public void testManagedAsyncSenderCloseAbortsInFlightCoordinatorDiscoveryLookup() throws Exception {
        final CountDownLatch accepted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        try (final ServerSocket silent = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            Thread acceptor = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = silent.accept()) {
                        accepted.countDown();
                        release.await(10, TimeUnit.SECONDS);
                    } catch (Exception ignored) {
                    }
                }
            }, "managed-sender-silent-discovery");
            acceptor.setDaemon(true);
            acceptor.start();
            try {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.builder(SCOPE, SSLContext.getDefault())
                        .expectedDatabaseId(DB_ID)
                        .addEndpoint("wss://127.0.0.1:" + silent.getLocalPort() + "/v1/discovery", "coord-1.internal")
                        .staleThresholdMillis(5_000L)
                        .maxHttpHeaderBytes(16_384)
                        .maxFrameBytes(65_536)
                        .build();
                try (CoordinatorDiscoveryClient discovery = new CoordinatorDiscoveryClient(cfg)) {
                    Sender sender = Sender.builder(Sender.Transport.WEBSOCKET)
                            .managedDiscovery(discovery, 10_000L)
                            .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                            .build();
                    try {
                        Assert.assertTrue("ASYNC managed sender must enter CoordinatorDiscoveryClient.lookupFresh()",
                                accepted.await(5, TimeUnit.SECONDS));
                    } finally {
                        long t0 = System.nanoTime();
                        sender.close();
                        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                        Assert.assertTrue("sender.close() must abort 10s uninterruptible TLS lookup promptly (< 2000 ms), took "
                                + elapsedMs + " ms", elapsedMs < 2_000L);
                    }
                    // Shared CoordinatorDiscoveryClient must NOT have been closed by sender.close().
                    ManagedDiscoveryClient.LookupResult probe = discovery.lookupFresh(50L);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, probe.outcome());
                    Assert.assertNotEquals("sender.close() must not close shared CoordinatorDiscoveryClient",
                            "client_closed", probe.reason());
                }
            } finally {
                release.countDown();
                acceptor.join(2_000L);
            }
        }
    }

    @Test
    public void testManagedConnectWalkCancelsInFlightUpgradeAndEnforcesDekkerOrdering() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443, "primary-a.internal");
            final ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
            final ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
            final ManagedCursor c12 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 12L);
            final ManagedCursor c13 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 13L);
            final ManagedCursor c14 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 14L);
            final ManagedCursor c15 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 15L);

            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup =
                    new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            ManagedDiscoveryClient.LookupResult.active(bindingA, c10)
                    );
            final StubDiscoveryClient discovery = new StubDiscoveryClient(nextLookup);
            final List<RecordingManagedClient> created = Collections.synchronizedList(new ArrayList<RecordingManagedClient>());

            // 1. Watch withdrawal during in-flight upgrade() invokes closeTraffic() and aborts connect as CANCELLED.
            final CountDownLatch inUpgrade = new CountDownLatch(1);
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                sender.setCursorEngine(new CursorSendEngine(null, 16_384L), true);
                final AtomicInteger callCount = new AtomicInteger();
                sender.setClientFactoryOverride(() -> {
                    int call = callCount.incrementAndGet();
                    RecordingManagedClient client;
                    if (call == 1) {
                        client = new RecordingManagedClient(inUpgrade, true, null);
                    } else if (call == 2) {
                        // Case 2: withdrawal fires inside upgrade() right before upgrade() returns.
                        // Post-upgrade Dekker check (clearCancelCallback() -> isCancelled()) must abort & close.
                        client = new RecordingManagedClient(null, false, new Runnable() {
                            @Override
                            public void run() {
                                discovery.emitProjection(c13, ManagedDiscoveryClient.WatchProjection.noActive("demoted"));
                            }
                        });
                    } else {
                        // Case 3: clean connect returns live client; subsequent withdrawal must NOT closeTraffic().
                        client = new RecordingManagedClient(null, false, null);
                    }
                    created.add(client);
                    return client;
                });

                // Start watch via public flush() -> ensureConnected() on call 1 (blocks in upgrade()).
                final AtomicReference<Throwable> call1Error = new AtomicReference<Throwable>();
                final CountDownLatch call1Done = new CountDownLatch(1);
                Thread t1 = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            sender.flush();
                        } catch (Throwable t) {
                            call1Error.set(t);
                        } finally {
                            call1Done.countDown();
                        }
                    }
                }, "managed-in-flight-upgrade");
                t1.setDaemon(true);
                t1.start();
                try {
                    Assert.assertTrue("connectWalkManaged must reach upgrade()", inUpgrade.await(5, TimeUnit.SECONDS));
                    Assert.assertNotNull("ensureConnected() must start managed watch", discovery.watchListener.get());
                    discovery.emitProjection(c11, ManagedDiscoveryClient.WatchProjection.noActive("failover"));
                    Assert.assertTrue("withdrawal must unblock in-flight upgrade promptly", call1Done.await(5, TimeUnit.SECONDS));
                } finally {
                    t1.join(2_000L);
                }
                Assert.assertTrue("expected QwpManagedDiscoveryUnavailableException(CANCELLED), got: " + call1Error.get(),
                        call1Error.get() instanceof QwpManagedDiscoveryUnavailableException
                                && ((QwpManagedDiscoveryUnavailableException) call1Error.get()).getReason()
                                == QwpManagedDiscoveryUnavailableException.Reason.CANCELLED);
                Assert.assertEquals("watch withdrawal must call closeTraffic() on in-flight client",
                        1, created.get(0).closeTrafficCalls.get());
                Assert.assertTrue("aborted client must be closed", created.get(0).closed.get());

                // 2. Post-upgrade withdrawal before clearCancelCallback() must throw CANCELLED and close client.
                nextLookup.set(ManagedDiscoveryClient.LookupResult.active(bindingA, c12));
                CursorWebSocketSendLoop.ReconnectFactory factory = sender.newReconnectFactory();
                try {
                    factory.reconnect();
                    Assert.fail("expected CANCELLED after withdrawal during upgrade");
                } catch (QwpManagedDiscoveryUnavailableException expected) {
                    Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.CANCELLED, expected.getReason());
                }
                Assert.assertTrue("post-upgrade cancelled client must be closed", created.get(1).closed.get());

                // 3. Clean reconnect returns client; later watch withdrawal must NOT invoke closeTraffic()
                //    on the already-established client because clearCancelCallback() ran before returning.
                nextLookup.set(ManagedDiscoveryClient.LookupResult.active(bindingA, c14));
                WebSocketClient established = factory.reconnect();
                try {
                    Assert.assertSame(created.get(2), established);
                    Assert.assertEquals(0, created.get(2).closeTrafficCalls.get());
                    discovery.emitProjection(c15, ManagedDiscoveryClient.WatchProjection.noActive("later_demote"));
                    Assert.assertEquals("clearCancelCallback() must prevent late withdrawal from closing established client",
                            0, created.get(2).closeTrafficCalls.get());
                } finally {
                    established.close();
                }
            } finally {
                for (int i = 0; i < created.size(); i++) {
                    created.get(i).close();
                }
            }
            Assert.assertEquals("sender.close() must close managedWatchHandle", 1, discovery.watchCloseCalls.get());
        });
    }

    @Test
    public void testManagedConnectWalkLookupWatchWiringAndClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443, "primary-a.internal");
            final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, 9444, "primary-b.internal");
            final ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
            final ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);

            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup =
                    new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            ManagedDiscoveryClient.LookupResult.active(bindingA, c10)
                    );
            final StubDiscoveryClient discovery = new StubDiscoveryClient(nextLookup);
            final List<RecordingManagedClient> created = Collections.synchronizedList(new ArrayList<RecordingManagedClient>());

            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 4_321L)) {
                sender.setClientFactoryOverride(() -> {
                    RecordingManagedClient c = new RecordingManagedClient(null, false, null);
                    created.add(c);
                    return c;
                });

                // 1. Initial connect invokes lookupFresh(4_321L), starts watch, wires Seam-2 binding/TLS peer/durable tiers.
                CursorWebSocketSendLoop.ReconnectFactory factory = sender.newReconnectFactory();
                WebSocketClient first = factory.reconnect();
                try {
                    Assert.assertEquals(1, discovery.lookupCalls.get());
                    Assert.assertEquals(4_321L, discovery.lastLookupTimeoutMs.get().longValue());
                    Assert.assertEquals(bindingA, created.get(0).capturedBinding);
                    Assert.assertEquals("primary-a.internal", created.get(0).capturedTlsPeerName);
                    Assert.assertEquals(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE,
                            created.get(0).capturedDurableTiers);
                    Assert.assertEquals("127.0.0.1", created.get(0).connectedHost);
                    Assert.assertEquals(9443, created.get(0).connectedPort);
                    Assert.assertEquals(bindingA, sender.getCurrentManagedBinding());
                } finally {
                    first.close();
                }

                // 2. Reconnect MUST call lookupFresh() again (never cache bindingA) and fail over to bindingB.
                nextLookup.set(ManagedDiscoveryClient.LookupResult.active(bindingB, c11));
                WebSocketClient second = factory.reconnect();
                try {
                    Assert.assertEquals("reconnect must perform fresh discovery lookup", 2, discovery.lookupCalls.get());
                    Assert.assertEquals(bindingB, created.get(1).capturedBinding);
                    Assert.assertEquals("primary-b.internal", created.get(1).capturedTlsPeerName);
                    Assert.assertEquals(9444, created.get(1).connectedPort);
                    Assert.assertEquals(bindingB, sender.getCurrentManagedBinding());
                } finally {
                    second.close();
                }
            } finally {
                for (int i = 0; i < created.size(); i++) {
                    created.get(i).close();
                }
            }
        });
    }

    @Test
    public void testManagedSenderBuilderValidationGuards() {
        final StubDiscoveryClient stub = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>());

        // 1. Non-WebSocket transports rejected.
        try {
            Sender.builder(Sender.Transport.HTTP).managedDiscovery(stub);
            Assert.fail("HTTP transport must reject managedDiscovery");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("WebSocket"));
        }
        try {
            Sender.builder(Sender.Transport.TCP).managedDiscovery(stub);
            Assert.fail("TCP transport must reject managedDiscovery");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("WebSocket"));
        }

        // 2. Null discovery client and non-positive lookup timeout rejected.
        try {
            Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery((ManagedDiscoveryClient) null);
            Assert.fail("null discovery client must be rejected");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("cannot be null"));
        }
        try {
            Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub, 0L);
            Assert.fail("lookupTimeoutMillis <= 0 must be rejected");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("> 0"));
        }

        // 3. Static address/port combined with managedDiscovery rejected (both orders).
        try {
            Sender.builder(Sender.Transport.WEBSOCKET).address("127.0.0.1:9000").managedDiscovery(stub).build();
            Assert.fail("static address + managedDiscovery must be rejected");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("static server addresses"));
        }
        try {
            Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub).address("127.0.0.1:9000").build();
            Assert.fail("managedDiscovery + static address must be rejected");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("static server addresses"));
        }

        // 4. disableCertificateValidation() / tls_verify=unsafe_off forbidden.
        try {
            Sender.builder(Sender.Transport.WEBSOCKET)
                    .managedDiscovery(stub)
                    .advancedTls()
                    .disableCertificateValidation()
                    .build();
            Assert.fail("disableCertificateValidation must be forbidden with managedDiscovery");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("verified TLS certificates"));
        }

        // 5. requestDurableAck(false) and requestDurableAck("local") forbidden.
        try {
            Sender.builder(Sender.Transport.WEBSOCKET)
                    .managedDiscovery(stub)
                    .requestDurableAck(false)
                    .build();
            Assert.fail("requestDurableAck(false) must be forbidden with managedDiscovery");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("STATUS_DURABLE_ACK"));
        }
        try {
            Sender.builder(Sender.Transport.WEBSOCKET)
                    .managedDiscovery(stub)
                    .requestDurableAck("local")
                    .build();
            Assert.fail("requestDurableAck(\"local\") must be forbidden with managedDiscovery");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("STATUS_DURABLE_ACK"));
        }

        // 6. Both enableTls().managedDiscovery() and managedDiscovery().enableTls() must succeed;
        //    duplicate explicit enableTls().enableTls() must still throw.
        Sender.builder(Sender.Transport.WEBSOCKET).enableTls().managedDiscovery(stub);
        Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub).enableTls();
        try {
            Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub).enableTls().enableTls();
            Assert.fail("duplicate explicit enableTls() must still throw");
        } catch (LineSenderException expected) {
            Assert.assertTrue(expected.getMessage().contains("tls was already enabled"));
        }
    }

    private static ManagedBinding bindingFor(
            String nodeId,
            long grantOrder,
            long endpointRevision,
            int port,
            String tlsIdentity
    ) {
        return new ManagedBinding(
                SCOPE,
                DB_ID,
                new ManagedIntentRef(INTENT_OP, DIGEST_BB),
                1L,
                new ManagedGrantRef(GRANT_OP, grantOrder, new ManagedIncarnation(nodeId, 1L)),
                endpointRevision,
                "wss://127.0.0.1:" + port,
                tlsIdentity
        );
    }

    private static final class RecordingManagedClient extends TestWebSocketClient {
        private final boolean blockUpgradeUntilCloseTraffic;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicInteger closeTrafficCalls = new AtomicInteger();
        private final CountDownLatch closeTrafficLatch = new CountDownLatch(1);
        private final CountDownLatch inUpgrade;
        private final Runnable onUpgradeBeforeReturn;
        private volatile ManagedBinding capturedBinding;
        private volatile int capturedDurableTiers;
        private volatile String capturedTlsPeerName;
        private volatile String connectedHost;
        private volatile int connectedPort;

        private RecordingManagedClient(
                CountDownLatch inUpgrade,
                boolean blockUpgradeUntilCloseTraffic,
                Runnable onUpgradeBeforeReturn
        ) {
            super(MANAGED_HTTP_CFG, PlainSocketFactory.INSTANCE);
            this.inUpgrade = inUpgrade;
            this.blockUpgradeUntilCloseTraffic = blockUpgradeUntilCloseTraffic;
            this.onUpgradeBeforeReturn = onUpgradeBeforeReturn;
        }

        @Override
        public void close() {
            closed.set(true);
            super.close();
        }

        @Override
        public void closeTraffic() {
            closeTrafficCalls.incrementAndGet();
            closeTrafficLatch.countDown();
            super.closeTraffic();
        }

        @Override
        public void connect(CharSequence host, int port) {
            this.connectedHost = host.toString();
            this.connectedPort = port;
        }

        @Override
        public boolean isServerDurableAckEnabled() {
            return true;
        }

        @Override
        public void setQwpDurableAckTiers(int tiers) {
            this.capturedDurableTiers = tiers;
            super.setQwpDurableAckTiers(tiers);
        }

        @Override
        public void setQwpManagedBinding(ManagedBinding binding) {
            this.capturedBinding = binding;
            super.setQwpManagedBinding(binding);
        }

        @Override
        public void setTlsPeerName(String tlsPeerName) {
            this.capturedTlsPeerName = tlsPeerName;
            super.setTlsPeerName(tlsPeerName);
        }

        @Override
        public void upgrade(CharSequence path, int timeout, CharSequence authorizationHeader) {
            if (inUpgrade != null) {
                inUpgrade.countDown();
            }
            if (blockUpgradeUntilCloseTraffic) {
                try {
                    if (!closeTrafficLatch.await(5, TimeUnit.SECONDS)) {
                        throw new RuntimeException("closeTraffic() was never called");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new HttpClientException("aborted by closeTraffic");
            }
            if (onUpgradeBeforeReturn != null) {
                onUpgradeBeforeReturn.run();
            }
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private static final class StubDiscoveryClient implements ManagedDiscoveryClient {
        private final AtomicReference<Long> lastLookupTimeoutMs = new AtomicReference<Long>(0L);
        private final AtomicInteger lookupCalls = new AtomicInteger();
        private final AtomicReference<LookupResult> nextLookup;
        private final AtomicInteger watchCloseCalls = new AtomicInteger();
        private final AtomicReference<WatchListener> watchListener = new AtomicReference<WatchListener>();

        private StubDiscoveryClient(AtomicReference<LookupResult> nextLookup) {
            this.nextLookup = nextLookup;
        }

        @Override
        public void close() {
        }

        @Override
        public LookupResult lookupFresh(long timeoutMs) {
            lookupCalls.incrementAndGet();
            lastLookupTimeoutMs.set(timeoutMs);
            LookupResult res = nextLookup.get();
            return res != null ? res : LookupResult.unavailable("authority_unavailable");
        }

        @Override
        public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
            watchListener.set(listener);
            return new WatchHandle() {
                @Override
                public void close() {
                    watchCloseCalls.incrementAndGet();
                }

                @Override
                public boolean isViewStale() {
                    return false;
                }
            };
        }

        private void emitProjection(ManagedCursor cursor, WatchProjection projection) {
            WatchListener l = watchListener.get();
            if (l != null) {
                l.onProjection(cursor, projection);
            }
        }
    }
}
