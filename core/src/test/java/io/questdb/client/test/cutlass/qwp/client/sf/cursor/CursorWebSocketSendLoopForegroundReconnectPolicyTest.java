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

package io.questdb.client.test.cutlass.qwp.client.sf.cursor;

import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.test.tools.TestWebSocketClient;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpAuthFailedException;
import io.questdb.client.cutlass.qwp.client.QwpDurableAckMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpOwnedByMismatchException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import io.questdb.client.SenderError;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SenderErrorDispatcher;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

public class CursorWebSocketSendLoopForegroundReconnectPolicyTest {
    private static final long SEGMENT_SIZE_BYTES = 16_384L;

    @Rule
    public final TemporaryFolder sfDir = TemporaryFolder.builder().assureDeletion().build();

    @Test
    public void testAsyncInitialAuthFailureSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(false,
                () -> new QwpAuthFailedException(401, "localhost", 1),
                "ws-upgrade-failed");
    }

    @Test
    public void testAsyncInitialDurableAckMismatchSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new QwpDurableAckMismatchException("localhost", 1, "primary"),
                "durable-ack-mismatch");
    }

    @Test
    public void testAsyncInitialManagedDiscoveryQuorumUnavailableRetriesAndConnects() throws Exception {
        assertAsyncInitialForegroundRetriesAndConnects(
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                        "authority_unavailable",
                        "quorum temporarily unavailable"
                ));
    }

    @Test
    public void testAsyncInitialManagedDiscoveryRefusedSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                        "not_authorized",
                        "coordinator refused client"
                ),
                "managed-discovery-refused",
                SenderError.Category.SECURITY_ERROR);
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                        "unauthenticated",
                        "mTLS principal unauthenticated"
                ),
                "managed-discovery-refused",
                SenderError.Category.SECURITY_ERROR);
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                        "authority_mismatch",
                        "wrong authority id"
                ),
                "managed-discovery-refused",
                SenderError.Category.PROTOCOL_VIOLATION);
    }

    @Test
    public void testAsyncInitialManagedNonRetriableHandshakeRefusalSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new QwpManagedHandshakeRefusedException(
                        503,
                        "unsupported_configuration",
                        null,
                        false,
                        "header buffer < 16 KiB"
                ),
                "managed-handshake-refused");
    }

    @Test
    public void testAsyncInitialManagedProtocolViolationSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(true,
                () -> new ManagedProtocolException(
                        ManagedProtocolException.Kind.TERM_REGRESSION,
                        "cursor term regressed"
                ),
                "managed-protocol-violation");
    }

    @Test
    public void testAsyncInitialManagedRetriableHandshakeRefusalRetriesAndConnects() throws Exception {
        assertAsyncInitialForegroundRetriesAndConnects(
                () -> new QwpManagedHandshakeRefusedException(
                        409,
                        "superseded",
                        "grant",
                        true,
                        "primary superseded"
                ));
        assertAsyncInitialForegroundRetriesAndConnects(
                () -> new QwpManagedHandshakeRefusedException(
                        429,
                        "capacity_exhausted",
                        null,
                        true,
                        "HTTP 429 rate limited"
                ));
    }

    @Test
    public void testAsyncInitialOwnedByMismatchSurfacesTerminalToTheCaller() throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(false,
                () -> new QwpOwnedByMismatchException("localhost", 1, "team_a", null),
                "ws-upgrade-failed: WebSocket upgrade failed: server did not confirm owned_by");
    }

    @Test
    public void testConnectCancellationInterruptsThreadBeforeRunningCancelAction() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                CountDownLatch enteredReconnect = new CountDownLatch(1);
                AtomicBoolean interruptedBeforeCancelAction = new AtomicBoolean(false);
                AtomicBoolean cancelActionRan = new AtomicBoolean(false);
                CursorWebSocketSendLoop.ReconnectFactory blockingFactory = new CursorWebSocketSendLoop.ReconnectFactory() {
                    @Override
                    public WebSocketClient reconnect() {
                        throw new AssertionError("expected cancellation overload");
                    }

                    @Override
                    public WebSocketClient reconnect(CursorWebSocketSendLoop.ConnectCancellation cancellation) {
                        final Thread ioThread = Thread.currentThread();
                        cancellation.publishCredentialPull(ioThread);
                        cancellation.publishCancelAction(() -> {
                            interruptedBeforeCancelAction.set(ioThread.isInterrupted());
                            cancelActionRan.set(true);
                            LockSupport.unpark(ioThread);
                        });
                        enteredReconnect.countDown();
                        try {
                            // Park without clearing interrupt status and hold until cancelAction observes
                            // ioThread.isInterrupted() and sets cancelActionRan, avoiding any interrupt-clear
                            // or early-exit race with ConnectCancellation.cancel().
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (!cancelActionRan.get() && System.nanoTime() < deadline) {
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                            }
                        } finally {
                            cancellation.clearCancelAction();
                            cancellation.clearCredentialPull();
                        }
                        throw new QwpManagedDiscoveryUnavailableException(
                                QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                                "request_cancelled",
                                "cancelled by close"
                        );
                    }
                };
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        blockingFactory,
                        1L,
                        4L,
                        DurableAckTiers.NONE,
                        0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                try {
                    loop.start();
                    Assert.assertTrue("reconnect must enter blocking lookup", enteredReconnect.await(5, TimeUnit.SECONDS));
                } finally {
                    loop.close();
                }
                Assert.assertTrue("ConnectCancellation.cancel() must run published cancelAction", cancelActionRan.get());
                Assert.assertTrue("ConnectCancellation.cancel() must interrupt thread BEFORE running cancelAction (Dekker)",
                        interruptedBeforeCancelAction.get());
            }
        });
    }

    @Test
    public void testConnectLoopBackoffRidesOutStaleUnparkPermitAndStopsOnClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                AtomicInteger attempts = new AtomicInteger();
                CountDownLatch enteredBackoff = new CountDownLatch(1);
                AtomicReference<Thread> ioThreadRef = new AtomicReference<>();
                CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                    ioThreadRef.set(Thread.currentThread());
                    if (attempts.incrementAndGet() == 1) {
                        // Prime a stale permit on the I/O thread (as JDK 8's Parker free list can leave
                        // on a newly started thread) so a bare parkNanos would collapse backoff to zero.
                        LockSupport.unpark(Thread.currentThread());
                    }
                    enteredBackoff.countDown();
                    throw new IOException("transient outage");
                };
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        factory,
                        5_000L,
                        10_000L,
                        DurableAckTiers.NONE,
                        0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                long closeElapsedMs;
                try {
                    loop.start();
                    Assert.assertTrue("reconnect loop did not attempt initial connect",
                            enteredBackoff.await(5, TimeUnit.SECONDS));
                    await(() -> {
                        Thread ioThread = ioThreadRef.get();
                        return ioThread != null && ioThread.getState() == Thread.State.TIMED_WAITING;
                    }, "I/O thread did not enter backoff parkNanos");
                    Assert.assertEquals("stale unpark permit must not skip backoff into attempt 2",
                            1, attempts.get());
                } finally {
                    long closeStartNanos = System.nanoTime();
                    loop.close();
                    closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                }
                Assert.assertTrue("close() during backoff took " + closeElapsedMs + " ms",
                        closeElapsedMs < 1_000L);
                Assert.assertEquals("close() during backoff must not start attempt 2", 1, attempts.get());
            }
        });
    }

    @Test
    public void testFirstConnectCatchUpFailureKeepsStartupTerminalArmed() throws Exception {
        // swapClient must not latch hasEverConnected before the dictionary
        // catch-up succeeds. An ASYNC first connect that completes the upgrade
        // and then dies inside the catch-up has never fully established a
        // connection, so a subsequent bad-credential rejection is still a
        // STARTUP failure and must latch the terminal -- not retry silently
        // while the sender buffers into store-and-forward forever.
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                CatchUpThenAuthFactory factory = new CatchUpThenAuthFactory();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        factory,
                        1L,
                        4L,
                        DurableAckTiers.NONE,
                        0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                try {
                    seedMirror(loop, "sym0"); // non-empty mirror => swapClient runs the catch-up
                    appendFrame(engine, (byte) 1);
                    loop.start();

                    await(() -> loop.getTerminalError() != null,
                            "an endpoint-policy failure after a failed first catch-up must latch the startup terminal");
                    Assert.assertTrue("the terminal must name the endpoint-policy failure, got: "
                                    + loop.getTerminalError().getMessage(),
                            loop.getTerminalError().getMessage().contains("ws-upgrade-failed"));
                    Assert.assertFalse("a connection whose catch-up failed was never fully established",
                            loop.hasEverConnected());
                    Assert.assertEquals("the auth rejection must latch on first sight",
                            2, factory.attempts());
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test
    public void testManagedRetryWarningsCarryTheFailureMessage() throws Exception {
        QwpManagedDiscoveryUnavailableException unavailable = new QwpManagedDiscoveryUnavailableException(
                QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                "authority_unavailable",
                "coord-1:9012 refused the connection"
        );
        QwpManagedHandshakeRefusedException refused = new QwpManagedHandshakeRefusedException(
                409,
                "superseded",
                "grant",
                true,
                "node-7 no longer holds the grant"
        );
        ManagedProtocolException violation = new ManagedProtocolException(
                ManagedProtocolException.Kind.TERM_REGRESSION,
                "term went from 9 to 8"
        );

        // The blocking initial connect.
        for (RuntimeException failure : Arrays.asList(unavailable, refused)) {
            AtomicInteger attempts = new AtomicInteger();
            List<String> warnings = TestUtils.captureWarnings(CursorWebSocketSendLoop.class, () -> {
                try {
                    CursorWebSocketSendLoop.connectWithRetry(() -> {
                        attempts.incrementAndGet();
                        throw failure;
                    }, 200L, 1L, 4L, "initial connect");
                    Assert.fail("the connect budget must run out");
                } catch (LineSenderException expected) {
                    Assert.assertSame(failure, expected.getCause());
                }
            });
            Assert.assertTrue(attempts.get() >= 1);
            TestUtils.assertAnyContains(warnings, "initial connect attempt 1: managed", failure.getMessage());
        }

        // The I/O loop's reconnect.
        TestUtils.assertAnyContains(
                TestUtils.captureWarnings(CursorWebSocketSendLoop.class, () -> assertForegroundRecovers(true, () -> unavailable, null)),
                "reconnect attempt 1: managed discovery unavailable", unavailable.getMessage());
        TestUtils.assertAnyContains(
                TestUtils.captureWarnings(CursorWebSocketSendLoop.class, () -> assertForegroundRecovers(true, () -> refused, null)),
                "reconnect attempt 1: managed handshake refused", refused.getMessage());
        TestUtils.assertAnyContains(
                TestUtils.captureWarnings(CursorWebSocketSendLoop.class, () -> assertForegroundRecovers(
                        true, () -> violation, SenderError.Category.PROTOCOL_VIOLATION)),
                "reconnect attempt 1: managed protocol violation", violation.getMessage());
    }

    @Test
    public void testOrphanManagedDiscoveryOutageRetriesUntilDiscoveryRecovers() throws Exception {
        for (QwpManagedDiscoveryUnavailableException.Reason reason
                : QwpManagedDiscoveryUnavailableException.Reason.values()) {
            if (reason != QwpManagedDiscoveryUnavailableException.Reason.REFUSED) {
                assertReconnectRecovers(
                        CursorWebSocketSendLoop.ReconnectPolicy.ORPHAN,
                        true,
                        () -> new QwpManagedDiscoveryUnavailableException(
                                reason, "authority_unavailable", "transient: " + reason),
                        null);
            }
        }
    }

    @Test
    public void testPostStartAuthFailureRetriesUntilCredentialsRecover() throws Exception {
        assertForegroundRecovers(false,
                () -> new QwpAuthFailedException(401, "localhost", 1),
                SenderError.Category.SECURITY_ERROR);
    }

    @Test
    public void testPostStartDurableAckMismatchRetriesUntilCapabilityRecovers() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpDurableAckMismatchException("localhost", 1, "primary"),
                SenderError.Category.PROTOCOL_VIOLATION);
    }

    @Test
    public void testPostStartManagedDiscoveryAuthorityMismatchDispatchesProtocolViolation() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                        "authority_mismatch",
                        "wrong authority id"
                ),
                SenderError.Category.PROTOCOL_VIOLATION);
    }

    @Test
    public void testPostStartManagedDiscoveryQuorumUnavailableRetriesWithoutErrorDispatch() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                        "authority_unavailable",
                        "quorum temporarily unavailable"
                ),
                null);
    }

    @Test
    public void testPostStartManagedDiscoveryRefusedRetriesAndDispatchesError() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                        "not_authorized",
                        "coordinator refused client"
                ),
                SenderError.Category.SECURITY_ERROR);
    }

    @Test
    public void testPostStartManagedNonRetriableHandshakeRefusalRetriesAndDispatchesError() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpManagedHandshakeRefusedException(
                        503,
                        "unsupported_configuration",
                        null,
                        false,
                        "header buffer < 16 KiB"
                ),
                SenderError.Category.PROTOCOL_VIOLATION);
    }

    @Test
    public void testPostStartManagedProtocolViolationRetriesAndDispatchesError() throws Exception {
        assertForegroundRecovers(true,
                () -> new ManagedProtocolException(
                        ManagedProtocolException.Kind.TERM_REGRESSION,
                        "cursor term regressed"
                ),
                SenderError.Category.PROTOCOL_VIOLATION);
    }

    @Test
    public void testPostStartManagedRetriableHandshakeRefusalRetriesWithoutErrorDispatch() throws Exception {
        assertForegroundRecovers(true,
                () -> new QwpManagedHandshakeRefusedException(
                        409,
                        "superseded",
                        "grant",
                        true,
                        "primary superseded"
                ),
                null);
    }

    @Test
    public void testPostStartOwnedByMismatchRetriesUntilCapabilityRecovers() throws Exception {
        assertForegroundRecovers(false,
                () -> new QwpOwnedByMismatchException("localhost", 1, "team_a", null),
                SenderError.Category.SECURITY_ERROR);
    }

    @Test
    public void testSyncConnectWithRetryBackoffRidesOutStaleUnparkPermit() throws Exception {
        assertSyncConnectMidBackoffInterrupt(true, "sync-stale-permit-backoff", "sync-stale-permit-worker");
    }

    @Test
    public void testSyncConnectWithRetryStopsAtARefusalAndRetriesTransientManagedFailures() {
        QwpManagedDiscoveryUnavailableException refusedLookup = new QwpManagedDiscoveryUnavailableException(
                QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                "not_authorized",
                "coordinator refused client"
        );
        QwpManagedHandshakeRefusedException refusedHandshake = new QwpManagedHandshakeRefusedException(
                503,
                "unsupported_configuration",
                null,
                false,
                "header buffer < 16 KiB"
        );
        QwpManagedDiscoveryUnavailableException transientLookup = new QwpManagedDiscoveryUnavailableException(
                QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                "authority_unavailable",
                "quorum temporarily unavailable"
        );
        QwpManagedHandshakeRefusedException transientHandshake = new QwpManagedHandshakeRefusedException(
                409,
                "superseded",
                "grant",
                true,
                "primary superseded"
        );
        for (RuntimeException refusal : Arrays.asList(refusedLookup, refusedHandshake)) {
            assertSyncConnectStopsAt(refusal);
            assertSyncConnectStopsAt(refusal, transientLookup, transientHandshake);
        }
    }

    @Test
    public void testSyncConnectWithRetryStopsImmediatelyOnInterruptClosedClientOrProtocolViolation() throws Exception {
        // 1. Interrupted thread on QUORUM_UNAVAILABLE must NOT busy-spin on LockSupport.parkNanos.
        AtomicInteger interruptAttempts = new AtomicInteger();
        Thread.currentThread().interrupt();
        try {
            try {
                CursorWebSocketSendLoop.connectWithRetry(
                        () -> {
                            interruptAttempts.incrementAndGet();
                            throw new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                                    "request_cancelled",
                                    "interrupted lookup"
                            );
                        },
                        10L,
                        100L,
                        30_000L,
                        "sync-interrupt-test"
                );
                Assert.fail("expected QwpManagedDiscoveryUnavailableException");
            } catch (QwpManagedDiscoveryUnavailableException expected) {
                Assert.assertEquals("interrupted SYNC connect must stop on attempt 1 without busy-spin",
                        1, interruptAttempts.get());
            }
        } finally {
            Thread.interrupted();
        }

        // 2. Closed discovery client ("client_closed") must fail fast on attempt 1.
        AtomicInteger closedAttempts = new AtomicInteger();
        try {
            CursorWebSocketSendLoop.connectWithRetry(
                    () -> {
                        closedAttempts.incrementAndGet();
                        throw new QwpManagedDiscoveryUnavailableException(
                                QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                                "client_closed",
                                "discovery client closed"
                        );
                    },
                    10L,
                    100L,
                    30_000L,
                    "sync-closed-test"
            );
            Assert.fail("expected QwpManagedDiscoveryUnavailableException");
        } catch (QwpManagedDiscoveryUnavailableException expected) {
            Assert.assertEquals(1, closedAttempts.get());
        }

        // 3. ManagedProtocolException must fail fast on attempt 1.
        AtomicInteger protoAttempts = new AtomicInteger();
        try {
            CursorWebSocketSendLoop.connectWithRetry(
                    () -> {
                        protoAttempts.incrementAndGet();
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.TERM_REGRESSION,
                                "cursor term regressed"
                        );
                    },
                    10L,
                    100L,
                    30_000L,
                    "sync-proto-test"
            );
            Assert.fail("expected ManagedProtocolException");
        } catch (ManagedProtocolException expected) {
            Assert.assertEquals(1, protoAttempts.get());
        }

        // 4. Interrupt arriving DURING backoff parkNanos must exit promptly without retrying.
        assertSyncConnectMidBackoffInterrupt(false, "sync-mid-backoff-interrupt", "sync-mid-backoff-worker");
    }

    private void assertAsyncInitialForegroundRetriesAndConnects(FailureSupplier failureSupplier) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            DropFirstConnectionHandler handler = new DropFirstConnectionHandler(true, false);
            try (TestWebSocketServer server = new TestWebSocketServer(handler, true);
                 CursorSendEngine engine = new CursorSendEngine(
                         sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                ScriptedFactory factory = new ScriptedFactory(server.getPort(), true, failureSupplier);
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        factory,
                        1L,
                        4L,
                        DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE,
                        10L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                List<SenderError> dispatched = Collections.synchronizedList(new ArrayList<>());
                SenderErrorDispatcher dispatcher = new SenderErrorDispatcher(dispatched::add, 16);
                loop.setErrorDispatcher(dispatcher);
                try {
                    long target = appendFrame(engine, (byte) 1);
                    loop.start();

                    await(() -> engine.ackedFsn() >= target || loop.getTerminalError() != null,
                            "transient managed refusal/unavailability during async startup must retry and deliver");
                    Assert.assertNull("transient managed refusal must not latch startup terminal",
                            loop.getTerminalError());
                    Assert.assertTrue("must retry past scripted failures", factory.attempts() >= 3);
                    Assert.assertTrue("transient managed retry must not dispatch policy error: " + dispatched,
                            dispatched.isEmpty());
                } finally {
                    loop.close();
                    dispatcher.close();
                }
            }
        });
    }

    /**
     * An endpoint-policy failure before the sender has EVER reached the server is a
     * startup problem, so it must reach the caller rather than retry silently: an
     * operator with wrong credentials has to learn that, not watch a mute sender
     * buffer forever. ASYNC startup has no caller left to throw at, so the terminal
     * is latched for {@code SenderErrorHandler} delivery and the {@code close()}
     * rethrow. Post-start the opposite holds -- see {@link #assertForegroundRecovers}.
     */
    private void assertAsyncInitialForegroundSurfacesTerminal(
            boolean durableAck,
            FailureSupplier failureSupplier,
            String expectedDetail
    ) throws Exception {
        assertAsyncInitialForegroundSurfacesTerminal(durableAck, failureSupplier, expectedDetail, null);
    }

    private void assertAsyncInitialForegroundSurfacesTerminal(
            boolean durableAck,
            FailureSupplier failureSupplier,
            String expectedDetail,
            SenderError.Category expectedCategory
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            DropFirstConnectionHandler handler = new DropFirstConnectionHandler(durableAck, false);
            try (TestWebSocketServer server = new TestWebSocketServer(handler, true);
                 CursorSendEngine engine = new CursorSendEngine(
                         sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                GatedFactory factory = new GatedFactory(
                        server.getPort(), durableAck, failureSupplier);
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        factory,
                        1L,
                        4L,
                        durableAck ? DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE : DurableAckTiers.NONE,
                        durableAck ? 10L : 0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                List<SenderError> dispatched = Collections.synchronizedList(new ArrayList<>());
                SenderErrorDispatcher dispatcher = new SenderErrorDispatcher(dispatched::add, 16);
                loop.setErrorDispatcher(dispatcher);
                try {
                    appendFrame(engine, (byte) 1);
                    loop.start();

                    await(() -> loop.getTerminalError() != null,
                            "an async initial endpoint-policy failure must latch a terminal");
                    Assert.assertTrue("the terminal must name the endpoint-policy failure, got: "
                                    + loop.getTerminalError().getMessage(),
                            loop.getTerminalError().getMessage().contains(expectedDetail));
                    // Never reached the server, so the terminal is a startup verdict.
                    Assert.assertFalse(loop.hasEverConnected());
                    // Latched on the FIRST rejection: retrying an endpoint-policy
                    // failure at startup is exactly the silent-buffering regression
                    // this pins. Attempts cannot climb once running flips false.
                    Assert.assertEquals("a startup endpoint-policy failure must not be retried",
                            1, factory.attempts());
                    if (expectedCategory != null) {
                        await(() -> !dispatched.isEmpty(),
                                "expected terminal SenderError dispatch with category " + expectedCategory);
                        Assert.assertEquals(expectedCategory, dispatched.get(0).getCategory());
                    }
                } finally {
                    factory.allowConnect();
                    loop.close();
                    dispatcher.close();
                }
            }
        });
    }

    /**
     * The post-start twin of {@link #assertAsyncInitialForegroundSurfacesTerminal}:
     * handing the loop a live client seeds {@code hasEverConnected}, so the sender is
     * past initialization and store-and-forward owns the buffered data. Every
     * endpoint-policy failure is then a transient to ride out, never a terminal
     * (Invariant B).
     */
    private void assertForegroundRecovers(
            boolean durableAck,
            FailureSupplier failureSupplier,
            SenderError.Category expectedErrorCategory
    ) throws Exception {
        assertReconnectRecovers(CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                durableAck, failureSupplier, expectedErrorCategory);
    }

    private void assertReconnectRecovers(
            CursorWebSocketSendLoop.ReconnectPolicy reconnectPolicy,
            boolean durableAck,
            FailureSupplier failureSupplier,
            SenderError.Category expectedErrorCategory
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            DropFirstConnectionHandler handler = new DropFirstConnectionHandler(durableAck, true);
            try (TestWebSocketServer server = new TestWebSocketServer(handler, true);
                 CursorSendEngine engine = new CursorSendEngine(
                         sfDir.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                WebSocketClient initialClient = connect(server.getPort(), durableAck);
                ScriptedFactory factory = new ScriptedFactory(
                        server.getPort(), durableAck, failureSupplier);
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        initialClient,
                        engine,
                        0L,
                        factory,
                        1L,
                        4L,
                        durableAck ? DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE : DurableAckTiers.NONE,
                        durableAck ? 10L : 0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                        0L,
                        0L,
                        reconnectPolicy,
                        0L);
                // Wire an error sink. Retrying is what the store-and-forward contract
                // demands, but until dispatchRetriedEndpointPolicyFailure existed the retry
                // was programmatically INVISIBLE: dispatchError ran only in the terminal
                // branches, so a revoked token produced nothing but a throttled slf4j WARN
                // -- in a library that ships embedded in user apps, often with no binding
                // configured -- and the failure eventually surfaced as "sf_max_total_bytes
                // too small", blaming disk sizing for an auth problem.
                List<SenderError> dispatched = Collections.synchronizedList(new ArrayList<>());
                SenderErrorDispatcher dispatcher =
                        new SenderErrorDispatcher(dispatched::add, 16);
                loop.setErrorDispatcher(dispatcher);
                try {
                    appendFrame(engine, (byte) 1);
                    loop.start();

                    await(() -> loop.getTotalReconnects() >= 1L
                                    || loop.getTerminalError() != null,
                            reconnectPolicy + " reconnect did not complete");
                    Assert.assertNull("post-start endpoint-policy failures must not stop the producer",
                            loop.getTerminalError());
                    if (expectedErrorCategory != null) {
                        await(() -> !dispatched.isEmpty(),
                                "a retried endpoint-policy failure must reach the error handler");
                        SenderError observed = dispatched.get(0);
                        Assert.assertEquals("the retry must be reported as retriable, not terminal",
                                SenderError.Policy.RETRIABLE, observed.getAppliedPolicy());
                        Assert.assertEquals("unexpected SenderError category",
                                expectedErrorCategory, observed.getCategory());
                    } else {
                        Assert.assertTrue("transient managed retry must not dispatch policy error: " + dispatched,
                                dispatched.isEmpty());
                    }
                    Assert.assertTrue("the reconnect loop must retry both scripted failures",
                            factory.attempts() >= 3);

                    long target = appendFrame(engine, (byte) 2);
                    await(() -> engine.ackedFsn() >= target || loop.getTerminalError() != null,
                            "foreground sender did not deliver after the policy failure cleared");
                    Assert.assertNull(loop.getTerminalError());
                    Assert.assertEquals(target, engine.ackedFsn());
                } finally {
                    loop.close();
                    dispatcher.close();
                    initialClient.close();
                }
            }
        });
    }

    private static long appendFrame(CursorSendEngine engine, byte marker) {
        long buffer = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < 16; i++) {
                Unsafe.getUnsafe().putByte(buffer + i, marker);
            }
            return engine.appendBlocking(buffer, 16);
        } finally {
            Unsafe.free(buffer, 16, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void assertSyncConnectMidBackoffInterrupt(
            boolean isStalePermitPrimed,
            String contextLabel,
            String threadName
    ) throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch enteredBackoff = new CountDownLatch(1);
        CountDownLatch workerDone = new CountDownLatch(1);
        AtomicReference<Throwable> workerError = new AtomicReference<>();
        AtomicBoolean isInterruptedAtExit = new AtomicBoolean(false);
        Thread worker = new Thread(() -> {
            try {
                if (isStalePermitPrimed) {
                    // Prime a stale unpark permit on the calling thread (reproducing JDK 8's
                    // recycled Parker free-list entry on a fresh Thread) before entering backoff.
                    LockSupport.unpark(Thread.currentThread());
                }
                CursorWebSocketSendLoop.connectWithRetry(
                        () -> {
                            attempts.incrementAndGet();
                            enteredBackoff.countDown();
                            throw new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                                    "authority_unavailable",
                                    "transient outage"
                            );
                        },
                        30_000L,
                        5_000L,
                        10_000L,
                        contextLabel
                );
            } catch (Throwable t) {
                workerError.set(t);
                isInterruptedAtExit.set(Thread.currentThread().isInterrupted());
            } finally {
                workerDone.countDown();
            }
        }, threadName);
        worker.setDaemon(true);
        worker.start();
        try {
            Assert.assertTrue(enteredBackoff.await(5, TimeUnit.SECONDS));
            await(() -> worker.getState() == Thread.State.TIMED_WAITING,
                    "worker did not enter backoff parkNanos");
            Assert.assertEquals("backoff must not skip into attempt 2 before interrupt",
                    1, attempts.get());
            long t0 = System.nanoTime();
            worker.interrupt();
            Assert.assertTrue("mid-backoff interrupt must unwind promptly", workerDone.await(2, TimeUnit.SECONDS));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            Assert.assertTrue("mid-backoff unwind took " + elapsedMs + " ms", elapsedMs < 1_000L);
            Assert.assertEquals("mid-backoff interrupt must not start attempt 2", 1, attempts.get());
            Assert.assertTrue("expected LineSenderException wrapping QwpManagedDiscoveryUnavailableException, got: " + workerError.get(),
                    workerError.get() instanceof LineSenderException
                            && workerError.get().getCause() instanceof QwpManagedDiscoveryUnavailableException);
            Assert.assertTrue("interrupt status must remain preserved on exit", isInterruptedAtExit.get());
        } finally {
            worker.interrupt();
            worker.join(2_000L);
        }
    }

    private static void assertSyncConnectStopsAt(RuntimeException refusal, RuntimeException... transientFailures) {
        AtomicInteger attempts = new AtomicInteger();
        try {
            CursorWebSocketSendLoop.connectWithRetry(
                    () -> {
                        int attempt = attempts.getAndIncrement();
                        if (attempt < transientFailures.length) {
                            throw transientFailures[attempt];
                        }
                        if (attempt == transientFailures.length) {
                            throw refusal;
                        }
                        // connectWithRetry() rethrows an Error at once, so a retry fails here and not after the budget.
                        throw new AssertionError("must not connect again after: " + refusal.getMessage());
                    },
                    CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_DURATION_MILLIS,
                    1L,
                    1L,
                    "sync-refusal-test"
            );
            Assert.fail("expected: " + refusal);
        } catch (RuntimeException e) {
            Assert.assertSame(refusal, e);
        }
        Assert.assertEquals(transientFailures.length + 1, attempts.get());
    }

    private static void await(Condition condition, String failureMessage) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.isTrue()) {
            if (System.nanoTime() >= deadline) {
                Assert.fail(failureMessage);
            }
            Thread.sleep(1L);
        }
    }

    private static WebSocketClient connect(int port, boolean durableAck) throws Exception {
        WebSocketClient client = WebSocketClientFactory.newPlainTextInstance();
        try {
            client.setQwpMaxVersion(1);
            client.setQwpDurableAckTiers(durableAck
                    ? DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE
                    : DurableAckTiers.NONE);
            client.setConnectTimeout(5_000);
            client.connect("localhost", port);
            client.upgrade("/write/v4", 5_000, null);
            return client;
        } catch (Throwable e) {
            client.close();
            throw e;
        }
    }

    private static void seedMirror(CursorWebSocketSendLoop loop, String symbol) {
        // Mirror entry layout: [len varint][utf8]. One symbol under 128 bytes
        // keeps the varint single-byte. The loop takes ownership of the buffer
        // and frees it with the mirror on close (the same contract
        // CursorWebSocketSendLoopCatchUpAlignmentTest.seedMirror relies on).
        byte[] bytes = symbol.getBytes(StandardCharsets.UTF_8);
        int total = 1 + bytes.length;
        long addr = Unsafe.malloc(total, MemoryTag.NATIVE_DEFAULT);
        Unsafe.getUnsafe().putByte(addr, (byte) bytes.length);
        for (int i = 0; i < bytes.length; i++) {
            Unsafe.getUnsafe().putByte(addr + 1 + i, bytes[i]);
        }
        loop.seedSentDictMirrorForTest(addr, total, 1);
    }

    @FunctionalInterface
    private interface Condition {
        boolean isTrue() throws Exception;
    }

    @FunctionalInterface
    private interface FailureSupplier {
        Exception get();
    }

    private static final class ScriptedFactory implements CursorWebSocketSendLoop.ReconnectFactory {
        private final AtomicInteger attempts = new AtomicInteger();
        private final boolean durableAck;
        private final FailureSupplier failureSupplier;
        private final int port;

        private ScriptedFactory(int port, boolean durableAck, FailureSupplier failureSupplier) {
            this.port = port;
            this.durableAck = durableAck;
            this.failureSupplier = failureSupplier;
        }

        int attempts() {
            return attempts.get();
        }

        @Override
        public WebSocketClient reconnect() throws Exception {
            if (attempts.incrementAndGet() <= 2) {
                throw failureSupplier.get();
            }
            return connect(port, durableAck);
        }
    }

    private static final class GatedFactory implements CursorWebSocketSendLoop.ReconnectFactory {
        private final AtomicInteger attempts = new AtomicInteger();
        private final boolean durableAck;
        private final FailureSupplier failureSupplier;
        private final int port;
        private volatile boolean connectAllowed;

        private GatedFactory(int port, boolean durableAck, FailureSupplier failureSupplier) {
            this.port = port;
            this.durableAck = durableAck;
            this.failureSupplier = failureSupplier;
        }

        void allowConnect() {
            connectAllowed = true;
        }

        int attempts() {
            return attempts.get();
        }

        @Override
        public WebSocketClient reconnect() throws Exception {
            attempts.incrementAndGet();
            if (!connectAllowed) {
                throw failureSupplier.get();
            }
            return connect(port, durableAck);
        }
    }

    private static final class DropFirstConnectionHandler
            implements TestWebSocketServer.WebSocketServerHandler {
        private static final String TABLE = "trades";
        private final boolean durableAck;
        private final boolean dropFirstConnection;
        private final Map<TestWebSocketServer.ClientHandler, long[]> wireSeqByConnection =
                new IdentityHashMap<>();
        private TestWebSocketServer.ClientHandler firstConnection;

        private DropFirstConnectionHandler(boolean durableAck, boolean dropFirstConnection) {
            this.durableAck = durableAck;
            this.dropFirstConnection = dropFirstConnection;
        }

        @Override
        public synchronized void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            long[] sequence = wireSeqByConnection.get(client);
            if (sequence == null) {
                sequence = new long[1];
                wireSeqByConnection.put(client, sequence);
                if (firstConnection == null) {
                    firstConnection = client;
                }
            }
            long wireSeq = sequence[0]++;
            try {
                client.sendBinary(okFrame(wireSeq));
                if (durableAck) {
                    client.sendBinary(durableAckFrame(wireSeq));
                }
                if (dropFirstConnection && client == firstConnection) {
                    client.close();
                }
            } catch (IOException ignored) {
                // The deliberate close may race the acknowledgement write.
            }
        }

        private static byte[] durableAckFrame(long seqTxn) {
            byte[] name = TABLE.getBytes(StandardCharsets.UTF_8);
            ByteBuffer bb = ByteBuffer.allocate(1 + 2 + 2 + name.length + 8)
                    .order(ByteOrder.LITTLE_ENDIAN);
            bb.put((byte) 0x02);
            bb.putShort((short) 1);
            bb.putShort((short) name.length);
            bb.put(name);
            bb.putLong(seqTxn);
            return bb.array();
        }

        private static byte[] okFrame(long wireSeq) {
            byte[] name = TABLE.getBytes(StandardCharsets.UTF_8);
            ByteBuffer bb = ByteBuffer.allocate(1 + 8 + 2 + 2 + name.length + 8)
                    .order(ByteOrder.LITTLE_ENDIAN);
            bb.put((byte) 0x00);
            bb.putLong(wireSeq);
            bb.putShort((short) 1);
            bb.putShort((short) name.length);
            bb.put(name);
            bb.putLong(wireSeq);
            return bb.array();
        }
    }

    private static final class CatchUpThenAuthFactory implements CursorWebSocketSendLoop.ReconnectFactory {
        private final AtomicInteger attempts = new AtomicInteger();

        int attempts() {
            return attempts.get();
        }

        @Override
        public WebSocketClient reconnect() throws Exception {
            if (attempts.incrementAndGet() == 1) {
                // The upgrade "succeeds" (the loop receives a live client), then
                // every send fails: swapClient's dictionary catch-up dies
                // mid-flight on the first connection.
                return new FailingSendClient();
            }
            throw new QwpAuthFailedException(401, "localhost", 1);
        }
    }

    private static final class FailingSendClient extends TestWebSocketClient {
        private FailingSendClient() {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
        }

        @Override
        public int getServerMaxBatchSize() {
            return 0; // no advertised cap: the catch-up ships one unchunked frame
        }

        @Override
        public int getServerQwpVersion() {
            return 1;
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
            throw new RuntimeException("transient wire failure during catch-up");
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
            throw new RuntimeException("transient wire failure during catch-up");
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }
}
