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
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpSchemaMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainer;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.ConnectStepNetworkFacade;
import io.questdb.client.test.tools.TestUtils;
import io.questdb.client.test.tools.TestWebSocketClient;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.SSLContext;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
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

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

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
            final ManagedCursor c16 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 16L);
            final ManagedCursor c17 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 17L);

            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup =
                    new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            lookupActive(bindingA, c10)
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
                        // The post-upgrade isCancelled() check must abort & close.
                        client = new RecordingManagedClient(null, false, new Runnable() {
                            @Override
                            public void run() {
                                discovery.emitProjection(c13, snapshotNoActive("demoted"));
                            }
                        });
                    } else {
                        // Case 3: clean connect returns live client; subsequent withdrawal must NOT closeTraffic().
                        // Case 4: upgrade() returns cleanly too, the withdrawal comes right after it.
                        client = new RecordingManagedClient(null, false, null);
                    }
                    created.add(client);
                    return client;
                });

                // Connect via public flush() -> ensureConnected() on call 1 (blocks in upgrade()).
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
                    Assert.assertNotNull("the connect round must start a managed watch", discovery.watchListener.get());
                    Assert.assertEquals("the watch must last as long as the round", 0, discovery.watchCloseCalls.get());
                    discovery.emitProjection(c11, snapshotNoActive("failover"));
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
                nextLookup.set(lookupActive(bindingA, c12));
                CursorWebSocketSendLoop.ReconnectFactory factory = sender.newReconnectFactory();
                try {
                    factory.reconnect();
                    Assert.fail("expected CANCELLED after withdrawal during upgrade");
                } catch (QwpManagedDiscoveryUnavailableException expected) {
                    Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.CANCELLED, expected.getReason());
                }
                Assert.assertTrue("post-upgrade cancelled client must be closed", created.get(1).closed.get());

                // 3. Clean reconnect returns client; a watch withdrawal that is delivered late, after the round
                //    closed its watch, must NOT invoke closeTraffic() on the already-established client because
                //    clearCancelCallback() ran before returning.
                nextLookup.set(lookupActive(bindingA, c14));
                WebSocketClient established = factory.reconnect();
                try {
                    Assert.assertSame(created.get(2), established);
                    Assert.assertEquals(0, created.get(2).closeTrafficCalls.get());
                    discovery.emitProjection(c15, snapshotNoActive("later_demote"));
                    Assert.assertEquals("clearCancelCallback() must prevent late withdrawal from closing established client",
                            0, created.get(2).closeTrafficCalls.get());
                } finally {
                    established.close();
                }

                // 4. A withdrawal between the two post-upgrade steps, clearCancelCallback() and isCancelled(), finds
                //    no callback and is seen by the check. In the opposite order the check misses it, the callback
                //    closes the socket, and the round returns a dead client as connected.
                nextLookup.set(lookupActive(bindingA, c16));
                sender.setManagedUpgradeWitnessForTesting(
                        () -> discovery.emitProjection(c17, snapshotNoActive("demoted")));
                try {
                    factory.reconnect();
                    Assert.fail("expected CANCELLED after withdrawal between the post-upgrade steps");
                } catch (QwpManagedDiscoveryUnavailableException expected) {
                    Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.CANCELLED, expected.getReason());
                }
                Assert.assertEquals("clearCancelCallback() must run before the withdrawal can reach the callback",
                        0, created.get(3).closeTrafficCalls.get());
                Assert.assertTrue("client cancelled after its upgrade must be closed", created.get(3).closed.get());
            } finally {
                for (int i = 0; i < created.size(); i++) {
                    created.get(i).close();
                }
            }
            Assert.assertEquals("every round must start its own watch", 4, discovery.watchCalls.get());
            Assert.assertEquals("every round must close its watch", 4, discovery.watchCloseCalls.get());
        });
    }

    @Test
    public void testManagedConnectWalkConfiguresTheClient() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    lookupActive(bindingAt(NODE_A, 1L, "wss://127.0.0.1:9443"), cursorAt(10L))));
            final AtomicReference<String> credential = new AtomicReference<String>("Bearer token-1");
            final ArrayDeque<RecordingManagedClient> clients = new ArrayDeque<RecordingManagedClient>();
            final RecordingManagedClient rejecting = clientRejectingCredential(() -> credential.set("Bearer token-2"));
            final RecordingManagedClient foreground = new RecordingManagedClient(null, false, null);
            final RecordingManagedClient background = new RecordingManagedClient(null, false, null);
            Collections.addAll(clients, rejecting, foreground, background);
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L, credential::get)) {
                sender.setClientFactoryOverride(clients::remove);

                Assert.assertEquals(0, sender.getServerMaxBatchSize());
                Assert.assertSame(foreground, sender.newReconnectFactory().reconnect());
                Assert.assertEquals("Bearer token-1", rejecting.capturedAuthorizationHeader);
                Assert.assertEquals("Bearer token-2", foreground.capturedAuthorizationHeader);
                Assert.assertTrue(foreground.isSchemaRequested);
                Assert.assertEquals(65_432, sender.getServerMaxBatchSize());

                Assert.assertSame(background, sender.newBackgroundReconnectFactory(() -> false).reconnect());
                Assert.assertEquals("Bearer token-2", background.capturedAuthorizationHeader);
                Assert.assertFalse("a drainer resends encoded frames", background.isSchemaRequested);

                // Unset, connect_timeout bounds a managed connect all the same.
                Assert.assertEquals(15_000, rejecting.capturedConnectTimeout);
                Assert.assertEquals(15_000, foreground.capturedConnectTimeout);
                Assert.assertEquals(15_000, background.capturedConnectTimeout);
            } finally {
                rejecting.close();
                foreground.close();
                background.close();
            }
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
                            lookupActive(bindingA, c10)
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
                nextLookup.set(lookupActive(bindingB, c11));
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
    public void testManagedConnectionEventsPerRound() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup =
                    new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
            final StubDiscoveryClient discovery = new StubDiscoveryClient(nextLookup);
            final BlockingQueue<SenderConnectionEvent> events = new LinkedBlockingQueue<SenderConnectionEvent>();
            final ArrayDeque<RecordingManagedClient> clients = new ArrayDeque<RecordingManagedClient>();
            final List<RecordingManagedClient> created = new ArrayList<RecordingManagedClient>();
            final String a = "127.0.0.1:9443";
            final String b = "127.0.0.1:9444";
            final String c = "localhost:9444";

            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                sender.setCursorEngine(new CursorSendEngine(null, 16_384L), true);
                sender.setConnectionListener(events::add);
                sender.setClientFactoryOverride(() -> {
                    RecordingManagedClient client = clients.remove();
                    created.add(client);
                    return client;
                });

                // Rounds that fail before the lookup names a primary have no endpoint.
                Throwable failure = null;
                try {
                    sender.flush();
                } catch (QwpManagedDiscoveryUnavailableException e) {
                    failure = e;
                }
                Assert.assertNotNull("flush() must report the failed lookup", failure);
                assertEvents(events, failure, "ALL_ENDPOINTS_UNREACHABLE null:-1 round=1");

                final CursorWebSocketSendLoop.ReconnectFactory factory = sender.newReconnectFactory();
                nextLookup.set(lookupNoActive("bootstrap", cursorAt(10L)));
                assertEvents(events, failRound(factory), "ALL_ENDPOINTS_UNREACHABLE null:-1 round=2");

                nextLookup.set(ManagedDiscoveryClient.LookupResult.refused("not_authorized"));
                assertEvents(events, failRound(factory), "ALL_ENDPOINTS_UNREACHABLE null:-1 round=3");

                // From here on the lookup succeeds, so a failed round names the primary.
                final ManagedBinding primaryA = bindingAt(NODE_A, 1L, "wss://" + a);
                nextLookup.set(lookupActive(primaryA, cursorAt(11L)));
                clients.add(clientFailingUpgrade(new HttpClientException("connection reset")));
                assertEvents(events, failRound(factory),
                        "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=1 round=4",
                        "ALL_ENDPOINTS_UNREACHABLE " + a + " round=4");

                clients.add(clientFailingUpgrade(new QwpManagedHandshakeRefusedException(
                        409, "superseded", "grant", true, "primary superseded")));
                assertEvents(events, failRound(factory),
                        "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=2 round=5",
                        "ALL_ENDPOINTS_UNREACHABLE " + a + " round=5");

                clients.add(clientFailingUpgrade(new IllegalStateException("unexpected")));
                assertEvents(events, failRound(factory),
                        "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=3 round=6",
                        "ALL_ENDPOINTS_UNREACHABLE " + a + " round=6");

                RecordingManagedClient withoutDurableAck = new RecordingManagedClient(null, false, null);
                withoutDurableAck.isDurableAckConfirmed = false;
                clients.add(withoutDurableAck);
                assertEvents(events, failRound(factory),
                        "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=4 round=7",
                        "ALL_ENDPOINTS_UNREACHABLE " + a + " round=7");

                clients.add(new RecordingManagedClient(null, false, () -> discovery.emitProjection(
                        cursorAt(12L), snapshotNoActive("failover"))));
                assertEvents(events, failRound(factory),
                        "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=5 round=8",
                        "ALL_ENDPOINTS_UNREACHABLE " + a + " round=8");

                // A rejected credential is reported by AUTH_FAILED alone.
                nextLookup.set(lookupActive(primaryA, cursorAt(13L)));
                clients.add(clientRejectingCredential(null));
                assertEvents(events, failRound(factory), "AUTH_FAILED " + a + " attempt=6 round=9");

                // A round that close() aborts is not a failed sweep. Only an attempt already made is reported.
                clients.add(new RecordingManagedClient(null, false, () -> {
                    sender.setClosedForTesting(true);
                    throw new HttpClientException("traffic closed");
                }));
                failure = failRound(factory);
                sender.setClosedForTesting(false);
                assertEvents(events, failure, "ENDPOINT_ATTEMPT_FAILED " + a + " attempt=7 round=10");

                nextLookup.set(ManagedDiscoveryClient.LookupResult.unavailable("request_cancelled"));
                discovery.onLookup = () -> sender.setClosedForTesting(true);
                failRound(factory); // round 11: no event, which the next assertion proves
                discovery.onLookup = null;
                sender.setClosedForTesting(false);

                nextLookup.set(lookupActive(primaryA, cursorAt(13L)));
                connectRound(factory, clients);
                assertEvents(events, null, "CONNECTED " + a + " attempt=8 round=12");

                nextLookup.set(ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
                failure = failRound(factory);
                assertEvents(events, null, "DISCONNECTED " + a + " round=12");
                assertEvents(events, failure, "ALL_ENDPOINTS_UNREACHABLE null:-1 round=13");

                // The endpoint decides between RECONNECTED and FAILED_OVER, not the grant owner or the path.
                nextLookup.set(lookupActive(
                        bindingAt(NODE_B, 2L, "wss://" + a), cursorAt(14L)));
                connectRound(factory, clients);
                assertEvents(events, null, "RECONNECTED " + a + " attempt=9 round=14");

                nextLookup.set(lookupActive(
                        bindingAt(NODE_B, 2L, "wss://" + a + "/other"), cursorAt(15L)));
                connectRound(factory, clients);
                assertEvents(events, null,
                        "DISCONNECTED " + a + " round=14",
                        "RECONNECTED " + a + " attempt=10 round=15");

                nextLookup.set(lookupActive(
                        bindingAt(NODE_B, 2L, "wss://" + b), cursorAt(16L)));
                connectRound(factory, clients);
                assertEvents(events, null,
                        "DISCONNECTED " + a + " round=15",
                        "FAILED_OVER " + b + " previous=" + a + " attempt=11 round=16");

                nextLookup.set(lookupActive(
                        bindingAt(NODE_B, 2L, "wss://" + c), cursorAt(17L)));
                connectRound(factory, clients);
                assertEvents(events, null,
                        "DISCONNECTED " + b + " round=16",
                        "FAILED_OVER " + c + " previous=" + b + " attempt=12 round=17");

                // A background drainer sends no events and does not advance the counters.
                final CursorWebSocketSendLoop.ReconnectFactory background =
                        sender.newBackgroundReconnectFactory(() -> false);
                clients.add(clientFailingUpgrade(new HttpClientException("connection reset")));
                failRound(background);
                connectRound(background, clients);
                nextLookup.set(ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
                failRound(background);
                failure = failRound(factory);
                assertEvents(events, null, "DISCONNECTED " + c + " round=17");
                assertEvents(events, failure, "ALL_ENDPOINTS_UNREACHABLE null:-1 round=18");
            } finally {
                closeAll(created);
                closeAll(clients);
            }
            Assert.assertTrue("unexpected events: " + events, events.isEmpty());
        });
    }

    @Test
    public void testManagedConnectionEventsWhenRefreshingRejectedCredential() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup =
                    new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
            final StubDiscoveryClient discovery = new StubDiscoveryClient(nextLookup);
            final BlockingQueue<SenderConnectionEvent> events = new LinkedBlockingQueue<SenderConnectionEvent>();
            final ArrayDeque<RecordingManagedClient> clients = new ArrayDeque<RecordingManagedClient>();
            final List<RecordingManagedClient> created = new ArrayList<RecordingManagedClient>();
            final AtomicReference<String> credential = new AtomicReference<String>("Bearer token-1");
            final AtomicReference<Runnable> onCredentialPull = new AtomicReference<Runnable>();
            final String a = "127.0.0.1:9443";

            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L, () -> {
                Runnable hook = onCredentialPull.getAndSet(null);
                if (hook != null) {
                    hook.run();
                }
                return credential.get();
            })) {
                sender.setCursorEngine(new CursorSendEngine(null, 16_384L), true);
                sender.setConnectionListener(events::add);
                sender.setClientFactoryOverride(() -> {
                    RecordingManagedClient client = clients.remove();
                    created.add(client);
                    return client;
                });
                Throwable failure = null;
                try {
                    sender.flush();
                } catch (QwpManagedDiscoveryUnavailableException e) {
                    failure = e;
                }
                assertEvents(events, failure, "ALL_ENDPOINTS_UNREACHABLE null:-1 round=1");

                // The refreshed credential is accepted: the rejection was no failure at all.
                final CursorWebSocketSendLoop.ReconnectFactory factory = sender.newReconnectFactory();
                nextLookup.set(lookupActive(
                        bindingAt(NODE_A, 1L, "wss://" + a), cursorAt(10L)));
                clients.add(clientRejectingCredential(() -> credential.set("Bearer token-2")));
                connectRound(factory, clients);
                assertEvents(events, null, "CONNECTED " + a + " attempt=1 round=2");

                // The primary is withdrawn during the refresh: the round fails, the endpoint did not.
                clients.add(clientRejectingCredential(() -> onCredentialPull.set(() -> {
                    credential.set("Bearer token-3");
                    discovery.emitProjection(
                            cursorAt(11L), snapshotNoActive("failover"));
                })));
                failure = failRound(factory);
                Assert.assertTrue("expected a cancelled round, got " + failure,
                        failure instanceof QwpManagedDiscoveryUnavailableException
                                && ((QwpManagedDiscoveryUnavailableException) failure).getReason()
                                == QwpManagedDiscoveryUnavailableException.Reason.CANCELLED);
                assertEvents(events, null, "DISCONNECTED " + a + " round=2");
                assertEvents(events, failure, "ALL_ENDPOINTS_UNREACHABLE " + a + " round=3");

                // The provider has no other credential, so the rejection stands.
                nextLookup.set(lookupActive(
                        bindingAt(NODE_A, 1L, "wss://" + a), cursorAt(12L)));
                clients.add(clientRejectingCredential(null));
                assertEvents(events, failRound(factory), "AUTH_FAILED " + a + " attempt=3 round=4");
            } finally {
                closeAll(created);
                closeAll(clients);
            }
            Assert.assertTrue("unexpected events: " + events, events.isEmpty());
        });
    }

    @Test
    public void testManagedRoundConnectsWithoutAWatchThatFails() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    lookupActive(bindingAt(NODE_A, 1L, "wss://127.0.0.1:9443"), cursorAt(10L))));
            final ArrayDeque<RecordingManagedClient> clients = new ArrayDeque<RecordingManagedClient>();
            final List<RecordingManagedClient> created = new ArrayList<RecordingManagedClient>();
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                sender.setClientFactoryOverride(() -> {
                    created.add(clients.getFirst());
                    return clients.remove();
                });
                final CursorWebSocketSendLoop.ReconnectFactory foreground = sender.newReconnectFactory();
                final CursorWebSocketSendLoop.ReconnectFactory background = sender.newBackgroundReconnectFactory(() -> false);

                discovery.onWatch = () -> {
                    throw new OutOfMemoryError("unable to create native thread");
                };
                Assert.assertEquals(
                        Collections.nCopies(2, "managed discovery watch could not start, connecting without it:"
                                + " java.lang.OutOfMemoryError: unable to create native thread"),
                        TestUtils.captureWarnings(QwpWebSocketSender.class, () -> {
                            connectRound(foreground, clients);
                            connectRound(background, clients);
                        }));

                discovery.onWatch = () -> {
                    throw new IllegalStateException("CoordinatorDiscoveryClient is closed");
                };
                Assert.assertEquals(
                        Collections.singletonList("managed discovery watch could not start, connecting without it:"
                                + " java.lang.IllegalStateException: CoordinatorDiscoveryClient is closed"),
                        TestUtils.captureWarnings(QwpWebSocketSender.class, () -> connectRound(foreground, clients)));
                Assert.assertEquals("there is no watch to close", 0, discovery.watchCloseCalls.get());

                discovery.onWatch = null;
                discovery.onWatchClose = () -> {
                    throw new AssertionError("close failed");
                };
                Assert.assertEquals(
                        Collections.singletonList("Error closing managed discovery watch: java.lang.AssertionError: close failed"),
                        TestUtils.captureWarnings(QwpWebSocketSender.class, () -> connectRound(foreground, clients)));
                for (RecordingManagedClient client : created) {
                    Assert.assertFalse("the connected client must stay open", client.closed.get());
                }
            } finally {
                closeAll(created);
                closeAll(clients);
            }
        });
    }

    @Test
    public void testManagedRoundWatchesFromLookupToOutcome() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicReference<ManagedDiscoveryClient.LookupResult> nextLookup = new AtomicReference<ManagedDiscoveryClient.LookupResult>();
            final StubDiscoveryClient discovery = new StubDiscoveryClient(nextLookup);
            final ArrayDeque<RecordingManagedClient> clients = new ArrayDeque<RecordingManagedClient>();
            final List<RecordingManagedClient> created = new ArrayList<RecordingManagedClient>();
            final Runnable onUpgrade = () -> discovery.calls.add("upgrade");
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                sender.setClientFactoryOverride(() -> {
                    created.add(clients.getFirst());
                    return clients.remove();
                });
                final CursorWebSocketSendLoop.ReconnectFactory[] factories = {
                        sender.newReconnectFactory(), sender.newBackgroundReconnectFactory(() -> false)
                };
                final String watch = "watch after=null delay=1000";
                long index = 10L;
                for (CursorWebSocketSendLoop.ReconnectFactory factory : factories) {
                    // The lookup fails.
                    nextLookup.set(ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
                    failRound(factory);
                    assertCalls(discovery, watch, "lookup", "watch closed");

                    // The connect succeeds.
                    nextLookup.set(lookupActive(bindingAt(NODE_A, 1L, "wss://127.0.0.1:9443"), cursorAt(index++)));
                    clients.add(new RecordingManagedClient(null, false, onUpgrade));
                    factory.reconnect();
                    assertCalls(discovery, watch, "lookup", "upgrade", "watch closed");

                    // The connect fails, with an exception and with an error.
                    clients.add(new RecordingManagedClient(null, false, () -> {
                        onUpgrade.run();
                        throw new HttpClientException("connection reset");
                    }));
                    failRound(factory);
                    assertCalls(discovery, watch, "lookup", "upgrade", "watch closed");
                    clients.add(new RecordingManagedClient(null, false, () -> {
                        onUpgrade.run();
                        throw new StackOverflowError();
                    }));
                    try {
                        factory.reconnect();
                        Assert.fail("the error must reach the caller");
                    } catch (StackOverflowError expected) {
                        // expected
                    }
                    assertCalls(discovery, watch, "lookup", "upgrade", "watch closed");

                    // The watch cancels the connect that hangs.
                    final CountDownLatch inUpgrade = new CountDownLatch(1);
                    clients.add(new RecordingManagedClient(inUpgrade, true, null));
                    final ManagedCursor withdrawal = cursorAt(index++);
                    final Thread coordinator = new Thread(() -> {
                        try {
                            if (inUpgrade.await(10, TimeUnit.SECONDS)) {
                                discovery.emitProjection(withdrawal, snapshotNoActive("failover"));
                            }
                        } catch (InterruptedException ignored) {
                            // the round then fails with another reason
                        }
                    }, "withdrawing-coordinator");
                    coordinator.start();
                    Throwable failure = failRound(factory);
                    coordinator.join(10_000L);
                    Assert.assertTrue("expected a cancelled round, got " + failure,
                            failure instanceof QwpManagedDiscoveryUnavailableException
                                    && ((QwpManagedDiscoveryUnavailableException) failure).getReason()
                                    == QwpManagedDiscoveryUnavailableException.Reason.CANCELLED);
                    assertCalls(discovery, watch, "lookup", "watch closed");
                }
            } finally {
                closeAll(created);
                closeAll(clients);
            }
        });
    }

    @Test
    public void testManagedRoundWatchesWithAClientThatKnowsNoDelay() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable")));
            final ManagedDiscoveryClient wrapper = new ManagedDiscoveryClient() {
                @Override
                public void close() {
                }

                @Override
                public LookupResult lookupFresh(long timeoutMs) {
                    return discovery.lookupFresh(timeoutMs);
                }

                @Override
                public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                    return discovery.watch(afterCursor, listener);
                }
            };
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(wrapper, 5_000L)) {
                sender.setClientFactoryOverride(() -> null);
                failRound(sender.newReconnectFactory());
                assertCalls(discovery, "watch after=null delay=0", "lookup", "watch closed");
            }
        });
    }

    @Test
    public void testManagedSenderCloseEndsTheWatchOfItsRound() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    ManagedDiscoveryClient.LookupResult.unavailable("request_cancelled")));
            final CountDownLatch inLookup = new CountDownLatch(1);
            final AtomicBoolean isInterrupted = new AtomicBoolean();
            discovery.onLookup = () -> {
                inLookup.countDown();
                try {
                    new CountDownLatch(1).await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    isInterrupted.set(true);
                    Thread.currentThread().interrupt();
                }
            };
            Sender sender = Sender.builder(Sender.Transport.WEBSOCKET)
                    .managedDiscovery(discovery)
                    .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                    .build();
            try {
                Assert.assertTrue(inLookup.await(10, TimeUnit.SECONDS));
                assertCalls(discovery, "watch after=null delay=1000", "lookup");
            } finally {
                sender.close();
            }
            Assert.assertTrue("close() must interrupt the lookup", isInterrupted.get());
            assertCalls(discovery, "watch closed");
        });
    }

    @Test
    public void testManagedSenderEventsFromStartupOutageToClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("managed-events").toPath();
            CertAndKey ca = ManagedTestPki.createCa("managed-events-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey primaryCert = ManagedTestPki.issueLeaf(
                    ca, "primary", new String[]{"primary.managed.test"}, null, new String[]{"127.0.0.1"});
            String identity = "sender.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender", new String[]{identity}, null, null);
            String tls = ";discovery_tls_roots=" + ca.writeCert(dir, "ca.pem")
                    + ";discovery_tls_cert=" + clientCert.writeCert(dir, "client.pem")
                    + ";discovery_tls_key=" + clientCert.writeKey(dir, "client.key") + ';';

            try (TestC5DiscoveryServer coordinator = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, identity);
                 TestManagedQwpServer primaryA = new TestManagedQwpServer(primaryCert, "t");
                 TestManagedQwpServer primaryB = new TestManagedQwpServer(primaryCert, "t")) {
                final String a = "127.0.0.1:" + primaryA.getPort();
                final String b = "127.0.0.1:" + primaryB.getPort();
                publishPrimary(coordinator, primaryA, bindingAt(NODE_A, 1L, "wss://" + a), 10L);
                coordinator.setQuorumUnavailable(true);

                final BlockingQueue<SenderConnectionEvent> events = new LinkedBlockingQueue<SenderConnectionEvent>();
                final AtomicInteger failedRounds = new AtomicInteger();
                String config = "wss::discovery=127.0.0.1:" + coordinator.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID + tls;
                try (Sender sender = Sender.builder(config)
                        .initialConnectMode(Sender.InitialConnectMode.SYNC)
                        .reconnectInitialBackoffMillis(10)
                        .reconnectMaxBackoffMillis(50)
                        .connectionListener(event -> {
                            events.add(event);
                            if (event.getKind() == SenderConnectionEvent.Kind.ALL_ENDPOINTS_UNREACHABLE
                                    && failedRounds.incrementAndGet() == 2) {
                                coordinator.setQuorumUnavailable(false);
                            }
                        })
                        .build()) {
                    // build() blocks through the outage, one event per failed lookup.
                    long round = assertFailedLookupsThen(events, 1L, "CONNECTED " + a + " attempt=1");
                    Assert.assertTrue("two failed rounds must precede CONNECTED, round=" + round, round >= 3L);

                    // The primary restarts on its address during an outage.
                    coordinator.setQuorumUnavailable(true);
                    primaryA.disconnectAllClients();
                    assertEvents(events, null, "DISCONNECTED " + a + " round=" + round);
                    assertFailedLookup(events, ++round);
                    assertFailedLookup(events, ++round);
                    publishPrimary(coordinator, primaryA, bindingAt(NODE_A, 2L, "wss://" + a), 11L);
                    coordinator.setQuorumUnavailable(false);
                    round = assertFailedLookupsThen(events, round + 1L, "RECONNECTED " + a + " attempt=2");

                    // The primary role moves to another node.
                    publishPrimary(coordinator, primaryB, bindingAt(NODE_B, 1L, "wss://" + b), 12L);
                    primaryA.disconnectAllClients();
                    assertEvents(events, null,
                            "DISCONNECTED " + a + " round=" + round,
                            "FAILED_OVER " + b + " previous=" + a + " attempt=3 round=" + (round + 1L));
                    round++;

                    // The sender closes during an outage.
                    coordinator.setQuorumUnavailable(true);
                    primaryB.disconnectAllClients();
                    assertEvents(events, null, "DISCONNECTED " + b + " round=" + round);
                    assertFailedLookup(events, ++round);
                    sender.close();
                    while (!events.isEmpty()) {
                        assertFailedLookup(events, ++round);
                    }
                }
            }
        });
    }

    @Test
    public void testManagedSenderEventsWhenBuildCannotUseThePrimary() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("managed-build-events").toPath();
            CertAndKey ca = ManagedTestPki.createCa("managed-build-events-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey primaryCert = ManagedTestPki.issueLeaf(
                    ca, "primary", new String[]{"primary.managed.test"}, null, new String[]{"127.0.0.1"});
            String identity = "sender.managed.test";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "sender", new String[]{identity}, null, null);
            String tls = ";discovery_tls_roots=" + ca.writeCert(dir, "ca.pem")
                    + ";discovery_tls_cert=" + clientCert.writeCert(dir, "client.pem")
                    + ";discovery_tls_key=" + clientCert.writeKey(dir, "client.key") + ';';

            try (TestC5DiscoveryServer coordinator = new TestC5DiscoveryServer(coordCert, ca, AUTH_ID, identity);
                 TestManagedQwpServer primary = new TestManagedQwpServer(primaryCert, "t")) {
                final String endpoint = "127.0.0.1:" + primary.getPort();
                String config = "wss::discovery=127.0.0.1:" + coordinator.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID + tls;
                publishPrimary(coordinator, primary, bindingAt(NODE_A, 1L, "wss://" + endpoint), 10L);

                // The primary accepts the upgrade but does not support schema lookups.
                assertBuildFails(config, Sender.SchemaMode.STRICT, endpoint, QwpSchemaMismatchException.class);

                primary.close();
                assertBuildFails(config, Sender.SchemaMode.AUTO, endpoint, HttpClientException.class);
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

    @Test
    public void testManagedWatchLogsNoWarningWhenItIsSilentOrEnds() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable")));
            try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                sender.setCursorEngine(new CursorSendEngine(null, 16_384L), true);
                sender.setClientFactoryOverride(() -> null);
                try {
                    sender.flush();
                    Assert.fail("flush() must report the failed lookup");
                } catch (QwpManagedDiscoveryUnavailableException expected) {
                    // the round leaves its listener behind
                }
                Assert.assertEquals(Collections.<String>emptyList(), TestUtils.captureWarnings(QwpWebSocketSender.class, () -> {
                    discovery.watchListener.get().onViewStale(30_000L);
                    discovery.watchListener.get().onResnapshotRequired("stream_closed");
                }));
                // A projection that contradicts an earlier one is still worth a warning.
                discovery.emitProjection(cursorAt(11L), snapshotNoActive("failover"));
                Assert.assertEquals(1, TestUtils.captureWarnings(QwpWebSocketSender.class, () -> discovery.emitProjection(
                        cursorAt(11L), snapshotNoActive("other"))).size());
            }
        });
    }

    @Test
    public void testPinsWithoutManagedConnectStringAreRefused() {
        final StubDiscoveryClient stub = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>());
        final String databaseId = "22222222-2222-4222-8222-222222222222";
        final String storageNamespace = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
        final Sender.LineSenderBuilder[] builders = {
                Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub).managedDatabaseId(databaseId),
                Sender.builder(Sender.Transport.WEBSOCKET).managedDatabaseId(databaseId).managedDiscovery(stub),
                Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(stub).managedStorageNamespace(storageNamespace),
                Sender.builder("ws::addr=127.0.0.1:1;").managedDatabaseId(databaseId),
                Sender.builder("http::addr=127.0.0.1:1;protocol_version=2;").managedStorageNamespace(storageNamespace)
        };
        for (int i = 0; i < builders.length; i++) {
            try (Sender ignored = builders[i].build()) {
                Assert.fail("build() must refuse builder " + i);
            } catch (LineSenderException expected) {
                Assert.assertEquals(
                        "builder " + i,
                        "managedDatabaseId and managedStorageNamespace work only with managedDiscovery(connectString);"
                                + " with your own ManagedDiscoveryClient, set the expected values on that client",
                        expected.getMessage()
                );
            }
        }
    }

    @Test(timeout = 120_000)
    public void testStopBeforeTheConnectionExistsEndsTheConnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))) {
                final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                        lookupActive(
                                bindingAt(NODE_A, 1L, "wss://127.0.0.1:" + silent.getLocalPort()), cursorAt(10L))));
                try (QwpWebSocketSender managed = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L);
                     QwpWebSocketSender fixed = QwpWebSocketSender.createForTesting("127.0.0.1", silent.getLocalPort())) {
                    for (ConnectStepNetworkFacade.Step step : ConnectStepNetworkFacade.UNCONNECTED_STEPS) {
                        for (int i = 0; i < 4; i++) {
                            final QwpWebSocketSender sender = i % 2 == 0 ? managed : fixed;
                            final boolean isBackground = i < 2;
                            final String message = step + (sender == managed ? ", managed" : ", fixed")
                                    + (isBackground ? ", background" : ", foreground");
                            final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade(step);
                            sender.setClientFactoryOverride(() -> WebSocketClientFactory.newPlainTextInstance(nf.newConfiguration()));
                            final BackgroundDrainer[] ref = new BackgroundDrainer[1];
                            ref[0] = new BackgroundDrainer(
                                    "no-slot", 16_384L, 1L << 20,
                                    isBackground
                                            ? sender.newBackgroundReconnectFactory(() -> ref[0].isStopRequested())
                                            : sender.newReconnectFactory(),
                                    60_000L, 1L, 1L, DurableAckTiers.NONE, 0L);
                            nf.hook = ref[0]::requestStop;
                            Assert.assertNull(message, ref[0].connectWithDurableAckRetry());
                            Assert.assertEquals(message, BackgroundDrainer.DrainOutcome.STOPPED, ref[0].outcome());
                            Assert.assertEquals(message, 1, nf.sockets.get());
                            Assert.assertEquals(message, step == ConnectStepNetworkFacade.Step.CONNECT ? 1 : 0, nf.connects.get());
                            Assert.assertEquals(message + ": a stopped connect must not wait for an upgrade", 0, nf.sends.get());
                            Assert.assertEquals(message, 0, nf.openAddrInfos.get());
                            Assert.assertEquals(message, 0, nf.openSockets.get());
                        }
                    }
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testStopInterruptsTheCredentialPullOfADrainer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                    ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable")));
            for (boolean isManaged : new boolean[]{true, false}) {
                final Sender.LineSenderBuilder builder = Sender.builder(Sender.Transport.WEBSOCKET);
                if (isManaged) {
                    builder.managedDiscovery(discovery);
                } else {
                    builder.address("127.0.0.1:1");
                }
                final Thread drainerThread = Thread.currentThread();
                final AtomicBoolean isInterrupted = new AtomicBoolean();
                final AtomicInteger pulls = new AtomicInteger();
                final BackgroundDrainer[] ref = new BackgroundDrainer[1];
                try (Sender sender = builder
                        .initialConnectMode(Sender.InitialConnectMode.ASYNC)
                        .httpTokenProvider(() -> {
                            // The I/O thread of the sender pulls too.
                            if (Thread.currentThread() == drainerThread) {
                                pulls.incrementAndGet();
                                ref[0].requestStop();
                                isInterrupted.set(Thread.interrupted());
                            }
                            return "token";
                        })
                        .build()) {
                    ref[0] = new BackgroundDrainer(
                            "no-slot", 16_384L, 1L << 20,
                            ((QwpWebSocketSender) sender).newBackgroundReconnectFactory(() -> ref[0].isStopRequested()),
                            60_000L, 1L, 1L, DurableAckTiers.NONE, 0L);
                    Assert.assertNull(ref[0].connectWithDurableAckRetry());
                }
                Assert.assertEquals("managed=" + isManaged, BackgroundDrainer.DrainOutcome.STOPPED, ref[0].outcome());
                Assert.assertEquals("managed=" + isManaged, 1, pulls.get());
                Assert.assertTrue("a stop must interrupt the credential pull, managed=" + isManaged, isInterrupted.get());
            }
        });
    }

    @Test(timeout = 60_000)
    public void testWithdrawalBeforeTheConnectionExistsEndsTheConnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))) {
                for (ConnectStepNetworkFacade.Step step : ConnectStepNetworkFacade.UNCONNECTED_STEPS) {
                    final StubDiscoveryClient discovery = new StubDiscoveryClient(new AtomicReference<ManagedDiscoveryClient.LookupResult>(
                            lookupActive(
                                    bindingAt(NODE_A, 1L, "wss://127.0.0.1:" + silent.getLocalPort()), cursorAt(10L))));
                    final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade(step);
                    nf.hook = () -> discovery.emitProjection(
                            cursorAt(11L), snapshotNoActive("failover"));
                    try (QwpWebSocketSender sender = QwpWebSocketSender.createManagedForTesting(discovery, 5_000L)) {
                        sender.setClientFactoryOverride(() -> WebSocketClientFactory.newPlainTextInstance(nf.newConfiguration()));
                        Throwable failure = failRound(sender.newReconnectFactory());
                        Assert.assertTrue(step + ": " + failure, failure instanceof QwpManagedDiscoveryUnavailableException);
                        Assert.assertEquals(step.name(), QwpManagedDiscoveryUnavailableException.Reason.CANCELLED,
                                ((QwpManagedDiscoveryUnavailableException) failure).getReason());
                    }
                    Assert.assertEquals(step.name(), step == ConnectStepNetworkFacade.Step.CONNECT ? 1 : 0, nf.connects.get());
                    Assert.assertEquals(step.name(), 0, nf.sends.get());
                    Assert.assertEquals(step.name(), 0, nf.openAddrInfos.get());
                    Assert.assertEquals(step.name(), 0, nf.openSockets.get());
                }
            }
        });
    }

    private static void assertBuildFails(
            String config,
            Sender.SchemaMode schemaMode,
            String endpoint,
            Class<? extends Throwable> expectedCause
    ) throws Exception {
        final BlockingQueue<SenderConnectionEvent> events = new LinkedBlockingQueue<SenderConnectionEvent>();
        boolean isBuilt = false;
        try (Sender ignored = Sender.builder(config).schemaMode(schemaMode).connectionListener(events::add).build()) {
            isBuilt = true;
        } catch (LineSenderException | HttpClientException expected) {
            // the events below carry the cause
        }
        Assert.assertFalse("build() must fail", isBuilt);
        final String[] expected = {
                "ENDPOINT_ATTEMPT_FAILED " + endpoint + " attempt=1 round=1",
                "ALL_ENDPOINTS_UNREACHABLE " + endpoint + " round=1"
        };
        for (String e : expected) {
            SenderConnectionEvent event = takeEvent(events);
            Assert.assertEquals(e, describe(event));
            Assert.assertTrue("unexpected cause " + event.getCause(), expectedCause.isInstance(event.getCause()));
        }
        Assert.assertTrue("unexpected events: " + events, events.isEmpty());
    }

    /**
     * Asserts the calls since the last assertion.
     */
    private static void assertCalls(StubDiscoveryClient discovery, String... expected) {
        Assert.assertEquals(Arrays.asList(expected), new ArrayList<String>(discovery.calls));
        discovery.calls.clear();
    }

    /**
     * Asserts the next events in order. Failure events must carry {@code cause}, the others none.
     */
    private static void assertEvents(
            BlockingQueue<SenderConnectionEvent> events,
            Throwable cause,
            String... expected
    ) throws Exception {
        for (String e : expected) {
            SenderConnectionEvent event = takeEvent(events);
            Assert.assertEquals(e, describe(event));
            boolean isFailure = event.getKind() == SenderConnectionEvent.Kind.ALL_ENDPOINTS_UNREACHABLE
                    || event.getKind() == SenderConnectionEvent.Kind.AUTH_FAILED
                    || event.getKind() == SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED;
            if (isFailure) {
                Assert.assertNotNull("a failure event needs a cause: " + e, cause);
            }
            Assert.assertSame("cause of " + e, isFailure ? cause : null, event.getCause());
        }
    }

    private static void assertFailedLookup(BlockingQueue<SenderConnectionEvent> events, long round) throws Exception {
        assertFailedLookup(takeEvent(events), round);
    }

    private static void assertFailedLookup(SenderConnectionEvent event, long round) {
        Assert.assertEquals("ALL_ENDPOINTS_UNREACHABLE null:-1 round=" + round, describe(event));
        Assert.assertTrue("unexpected cause " + event.getCause(),
                event.getCause() instanceof QwpManagedDiscoveryUnavailableException);
    }

    /**
     * Skips any number of consecutive failed lookups, then asserts {@code expected} in the round after them.
     *
     * @return the round of the {@code expected} event
     */
    private static long assertFailedLookupsThen(
            BlockingQueue<SenderConnectionEvent> events,
            long firstRound,
            String expected
    ) throws Exception {
        long round = firstRound;
        SenderConnectionEvent event = takeEvent(events);
        while (event.getKind() == SenderConnectionEvent.Kind.ALL_ENDPOINTS_UNREACHABLE) {
            assertFailedLookup(event, round++);
            event = takeEvent(events);
        }
        Assert.assertEquals(expected + " round=" + round, describe(event));
        Assert.assertNull(event.getCause());
        return round;
    }

    private static ManagedBinding bindingAt(String nodeId, long generation, String origin) {
        return new ManagedBinding(
                SCOPE,
                DB_ID,
                new ManagedIntentRef(INTENT_OP, DIGEST_BB),
                1L,
                new ManagedGrantRef(GRANT_OP, 1L, new ManagedIncarnation(nodeId, generation)),
                1L,
                origin,
                "primary.managed.test"
        );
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

    private static RecordingManagedClient clientFailingUpgrade(RuntimeException failure) {
        return new RecordingManagedClient(null, false, () -> {
            throw failure;
        });
    }

    private static RecordingManagedClient clientRejectingCredential(Runnable onRejection) {
        RecordingManagedClient client = new RecordingManagedClient(null, false, () -> {
            if (onRejection != null) {
                onRejection.run();
            }
            throw new HttpClientException("WebSocket upgrade failed");
        });
        client.rejectStatusCode = 401;
        return client;
    }

    private static void closeAll(Iterable<RecordingManagedClient> clients) {
        for (RecordingManagedClient client : clients) {
            client.close();
        }
    }

    private static void connectRound(
            CursorWebSocketSendLoop.ReconnectFactory factory,
            ArrayDeque<RecordingManagedClient> clients
    ) throws Exception {
        RecordingManagedClient expected = new RecordingManagedClient(null, false, null);
        clients.add(expected);
        Assert.assertSame(expected, factory.reconnect());
    }

    private static ManagedCursor cursorAt(long index) {
        return new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, index);
    }

    private static String describe(SenderConnectionEvent event) {
        StringBuilder sb = new StringBuilder();
        sb.append(event.getKind()).append(' ').append(event.getHost()).append(':').append(event.getPort());
        if (event.getPreviousHost() != null || event.getPreviousPort() != SenderConnectionEvent.NO_PORT) {
            sb.append(" previous=").append(event.getPreviousHost()).append(':').append(event.getPreviousPort());
        }
        if (event.getAttemptNumber() != SenderConnectionEvent.NO_ATTEMPT_NUMBER) {
            sb.append(" attempt=").append(event.getAttemptNumber());
        }
        return sb.append(" round=").append(event.getRoundNumber()).toString();
    }

    private static Throwable failRound(CursorWebSocketSendLoop.ReconnectFactory factory) throws Exception {
        try {
            factory.reconnect();
        } catch (RuntimeException e) {
            return e;
        }
        throw new AssertionError("the connect round must fail");
    }

    private static ManagedDiscoveryClient.LookupResult lookupActive(ManagedBinding binding, ManagedCursor cursor) {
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
        return ManagedDiscoveryClient.LookupResult.ok(
                new DiscoverySnapshot(PrimaryProjection.active(binding), Collections.singletonList(primaryServer)),
                cursor
        );
    }

    private static ManagedDiscoveryClient.LookupResult lookupNoActive(String reason, ManagedCursor cursor) {
        return ManagedDiscoveryClient.LookupResult.ok(snapshotNoActive(reason), cursor);
    }

    private static DiscoverySnapshot snapshotNoActive(String reason) {
        return new DiscoverySnapshot(PrimaryProjection.noActive(reason), Collections.<DiscoveryServer>emptyList());
    }

    private static void publishPrimary(
            TestC5DiscoveryServer coordinator,
            TestManagedQwpServer primary,
            ManagedBinding binding,
            long index
    ) {
        primary.setExpectedBinding(binding.base64UrlBinding());
        ManagedCursor cursor = cursorAt(index);
        coordinator.setState(cursor, lookupActive(binding, cursor));
    }

    private static SenderConnectionEvent takeEvent(BlockingQueue<SenderConnectionEvent> events) throws Exception {
        SenderConnectionEvent event = events.poll(10, TimeUnit.SECONDS);
        Assert.assertNotNull("timed out waiting for a connection event", event);
        return event;
    }

    private static final class RecordingManagedClient extends TestWebSocketClient {
        private final boolean blockUpgradeUntilCloseTraffic;
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicInteger closeTrafficCalls = new AtomicInteger();
        private final CountDownLatch closeTrafficLatch = new CountDownLatch(1);
        private final CountDownLatch inUpgrade;
        private final Runnable onUpgradeBeforeReturn;
        private volatile ManagedBinding capturedBinding;
        private volatile String capturedAuthorizationHeader;
        private volatile int capturedConnectTimeout = -1;
        private volatile int capturedDurableTiers;
        private volatile String capturedTlsPeerName;
        private volatile String connectedHost;
        private volatile int connectedPort;
        private volatile boolean isDurableAckConfirmed = true;
        private volatile boolean isSchemaRequested;
        private volatile int rejectStatusCode;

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
        public int getServerMaxBatchSize() {
            return 65_432;
        }

        @Override
        public int getUpgradeStatusCode() {
            return rejectStatusCode;
        }

        @Override
        public boolean isServerDurableAckEnabled() {
            return isDurableAckConfirmed;
        }

        @Override
        public void requestQwpSchema() {
            this.isSchemaRequested = true;
            super.requestQwpSchema();
        }

        @Override
        public void setConnectTimeout(int connectTimeoutMillis) {
            this.capturedConnectTimeout = connectTimeoutMillis;
            super.setConnectTimeout(connectTimeoutMillis);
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
            this.capturedAuthorizationHeader = authorizationHeader == null ? null : authorizationHeader.toString();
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
        private final List<String> calls = Collections.synchronizedList(new ArrayList<String>());
        private final AtomicReference<Long> lastLookupTimeoutMs = new AtomicReference<Long>(0L);
        private final AtomicInteger lookupCalls = new AtomicInteger();
        private final AtomicReference<LookupResult> nextLookup;
        private final AtomicInteger watchCalls = new AtomicInteger();
        private final AtomicInteger watchCloseCalls = new AtomicInteger();
        private final AtomicReference<WatchListener> watchListener = new AtomicReference<WatchListener>();
        private volatile Runnable onLookup;
        private volatile Runnable onWatch;
        private volatile Runnable onWatchClose;

        private StubDiscoveryClient(AtomicReference<LookupResult> nextLookup) {
            this.nextLookup = nextLookup;
        }

        @Override
        public void close() {
        }

        @Override
        public LookupResult lookupFresh(long timeoutMs) {
            calls.add("lookup");
            lookupCalls.incrementAndGet();
            lastLookupTimeoutMs.set(timeoutMs);
            Runnable hook = onLookup;
            if (hook != null) {
                hook.run();
            }
            LookupResult res = nextLookup.get();
            return res != null ? res : LookupResult.unavailable("authority_unavailable");
        }

        @Override
        public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
            return watch(afterCursor, listener, 0L);
        }

        @Override
        public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener, long attachDelayMillis) {
            calls.add("watch after=" + afterCursor + " delay=" + attachDelayMillis);
            watchCalls.incrementAndGet();
            Runnable hook = onWatch;
            if (hook != null) {
                hook.run();
            }
            watchListener.set(listener);
            return new WatchHandle() {
                @Override
                public void close() {
                    calls.add("watch closed");
                    watchCloseCalls.incrementAndGet();
                    Runnable hook = onWatchClose;
                    if (hook != null) {
                        hook.run();
                    }
                }

                @Override
                public boolean isViewStale() {
                    return false;
                }
            };
        }

        private void emitProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            WatchListener l = watchListener.get();
            if (l != null) {
                l.onProjection(cursor, snapshot);
            }
        }
    }
}
