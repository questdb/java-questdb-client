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

import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.auth.TokenUnavailableException;
import io.questdb.client.cutlass.auth.FileTokenStore;
import io.questdb.client.cutlass.auth.OidcDeviceAuth;
import io.questdb.client.cutlass.auth.PersistedToken;
import io.questdb.client.cutlass.auth.TokenStoreKey;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.cutlass.http.client.WebSocketFrameHandler;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpCredentialUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpDurableAckMismatchException;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainer;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.cutlass.auth.MockOidcServer;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.NoBrowserLaunch;
import io.questdb.client.test.tools.TestUtils;
import io.questdb.client.test.tools.TestWebSocketClient;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Regression suite for issues #144, #145, and #146:
 * <ul>
 *   <li>#144: {@code connectWalk} pre-attempt pacing park loop honors interrupts on
 *       external callers, clears stray interrupts on the private I/O thread while
 *       running, and uses saturating {@code TimeUnit.MILLISECONDS.toNanos} +
 *       elapsed-time subtraction instead of raw {@code * 1_000_000L}.</li>
 *   <li>#145: Reconnect backoff arithmetic ({@code backoffMillis + jitter},
 *       {@code backoffMillis * 2}, {@code dose <<= shift}, and nanos conversion)
 *       saturates cleanly across {@code connectWithRetry}, {@code connectWalk},
 *       {@code failPaced}, {@code failExemptPaced}, and {@code BackgroundDrainer}
 *       for extreme {@code reconnect_*_backoff_millis} values up to {@code Long.MAX_VALUE}.</li>
 *   <li>#146: Stray interrupts delivered to {@code CursorWebSocketSendLoop}'s private
 *       I/O thread while {@code running == true} (such as {@code OidcDeviceAuth.close()}
 *       interrupting {@code FileTokenStore.inLock()} or a custom {@code HttpTokenProvider}
 *       restoring interrupt status on a retriable throw) are cleared on retry boundaries
 *       so backoff parks do not degrade into a 0 ms spin and subsequent attempts (such as
 *       managed discovery lookups) recover cleanly.</li>
 * </ul>
 */
public class CursorWebSocketSendLoopBackoffAndInterruptTest {

    @ClassRule
    public static final NoBrowserLaunch NO_BROWSER = new NoBrowserLaunch();

    private static final int SEGMENT_SIZE_BYTES = 16_384;

    @Rule
    public final TemporaryFolder temp = TemporaryFolder.builder().assureDeletion().build();

    @Test(timeout = 30_000)
    public void testConnectLoopForTestPreAttemptPacingExitsImmediatelyWhenInterrupted() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                AtomicInteger attempts = new AtomicInteger();
                AtomicBoolean factorySawInterrupt = new AtomicBoolean();
                AtomicReference<CursorWebSocketSendLoop> loopRef = new AtomicReference<>();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null, engine, 0L,
                        () -> {
                            attempts.incrementAndGet();
                            factorySawInterrupt.set(Thread.currentThread().isInterrupted());
                            // Stop the walk cleanly on attempt 1.
                            loopRef.get().close();
                            return null;
                        },
                        100L, 10_000L);
                loopRef.set(loop);
                loop.setRunningForTest(true);

                AtomicBoolean interruptedAfterReturn = new AtomicBoolean();
                AtomicReference<Throwable> workerError = new AtomicReference<>();
                long startNanos = System.nanoTime();
                Thread caller = new Thread(() -> {
                    try {
                        // Enter connectLoopForTest on a non-I/O caller thread with the interrupt flag set.
                        // Pre-fix: the paceFirstAttemptMillis loop ignored isInterrupted() and busy-spun
                        // at 100% CPU for 10..20 seconds.
                        Thread.currentThread().interrupt();
                        loop.connectLoopForTest(new IOException("nack"), "reconnect", 10_000L);
                        interruptedAfterReturn.set(Thread.currentThread().isInterrupted());
                    } catch (Throwable t) {
                        workerError.set(t);
                    }
                }, "pacing-interrupted-caller");
                caller.setDaemon(true);
                caller.start();
                try {
                    caller.join(5_000L);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

                    Assert.assertFalse("pre-attempt pacing spun instead of honoring caller interrupt", caller.isAlive());
                    Assert.assertNull("unexpected error: " + workerError.get(), workerError.get());
                    Assert.assertEquals("factory should have been reached once after interrupted pacing unwind",
                            1, attempts.get());
                    Assert.assertTrue("non-I/O caller interrupt flag must be preserved into factory",
                            factorySawInterrupt.get());
                    Assert.assertTrue("non-I/O caller interrupt flag must remain preserved on return",
                            interruptedAfterReturn.get());
                    Assert.assertTrue("interrupted pre-attempt pacing must exit promptly, took " + elapsedMs + "ms",
                            elapsedMs < 2_000L);
                } finally {
                    loop.close();
                    caller.interrupt();
                    caller.join(2_000L);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testConnectLoopForTestPreAttemptPacingSaturatesLongMaxValueAndHonorsInterrupt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                AtomicInteger attempts = new AtomicInteger();
                AtomicReference<CursorWebSocketSendLoop> loopRef = new AtomicReference<>();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null, engine, 0L,
                        () -> {
                            attempts.incrementAndGet();
                            loopRef.get().close();
                            return null;
                        },
                        100L, 1_000L);
                loopRef.set(loop);
                loop.setRunningForTest(true);

                AtomicReference<Throwable> workerError = new AtomicReference<>();
                AtomicBoolean interruptedAfterReturn = new AtomicBoolean();
                CountDownLatch entered = new CountDownLatch(1);
                Thread caller = new Thread(() -> {
                    try {
                        entered.countDown();
                        // Pre-fix: (Long.MAX_VALUE + jitter) * 1_000_000L wrapped negative or small,
                        // collapsing or corrupting the pre-attempt pacing park.
                        loop.connectLoopForTest(new IOException("nack"), "reconnect", Long.MAX_VALUE);
                        interruptedAfterReturn.set(Thread.currentThread().isInterrupted());
                    } catch (Throwable t) {
                        workerError.set(t);
                    }
                }, "pacing-max-value-caller");
                caller.setDaemon(true);
                caller.start();
                try {
                    Assert.assertTrue(entered.await(5, TimeUnit.SECONDS));
                    await(() -> caller.getState() == Thread.State.TIMED_WAITING,
                            "caller with Long.MAX_VALUE pacing did not park in TIMED_WAITING (raw nanos wrap)");
                    Assert.assertEquals("no connect attempt may fire while parked in Long.MAX_VALUE pacing",
                            0, attempts.get());

                    long interruptStart = System.nanoTime();
                    caller.interrupt();
                    caller.join(5_000L);
                    long unwindMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - interruptStart);

                    Assert.assertFalse("caller did not unwind after interrupt", caller.isAlive());
                    Assert.assertNull("unexpected error: " + workerError.get(), workerError.get());
                    Assert.assertEquals("factory should run once after pacing exits", 1, attempts.get());
                    Assert.assertTrue("caller interrupt status must be preserved", interruptedAfterReturn.get());
                    Assert.assertTrue("interrupt unwind took too long: " + unwindMs + "ms", unwindMs < 2_000L);
                } finally {
                    loop.close();
                    caller.interrupt();
                    caller.join(2_000L);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSenderFromConfigWithMaxLongBackoffsRespectsMaxDurationBudgetWithoutSpin() throws Exception {
        int closedPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            closedPort = ss.getLocalPort();
        }
        String conf = "ws::addr=127.0.0.1:" + closedPort
                + ";reconnect_max_duration_millis=50"
                + ";reconnect_initial_backoff_millis=" + Long.MAX_VALUE
                + ";reconnect_max_backoff_millis=" + Long.MAX_VALUE + ";";

        long startNanos = System.nanoTime();
        try (Sender ignored = Sender.fromConfig(conf)) {
            Assert.fail("expected LineSenderException against closed port");
        } catch (LineSenderException expected) {
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            Assert.assertTrue("expected budget-exhaustion summary, got: " + expected.getMessage(),
                    expected.getMessage().contains("failed after"));
            Assert.assertTrue("Sender.fromConfig with Long.MAX_VALUE backoffs must honor 50ms budget, took "
                    + elapsedMs + "ms", elapsedMs < 2_000L);
            Assert.assertTrue("expected bounded attempts (no 0ms spin), got: " + expected.getMessage(),
                    expected.getMessage().contains("/ 1 attempts")
                            || expected.getMessage().contains("/ 2 attempts")
                            || expected.getMessage().contains("/ 3 attempts"));
        }
    }

    @Test(timeout = 30_000)
    public void testConnectWithRetrySaturatesBackoffAdditionAndDoublingWithoutZeroMsSpin() {
        // Test both Long.MAX_VALUE and (Long.MAX_VALUE >>> 1) + 1 (doubling overflow boundary).
        long[] extremeBackoffs = new long[]{
                Long.MAX_VALUE,
                (Long.MAX_VALUE >>> 1) + 1L
        };
        for (long extreme : extremeBackoffs) {
            AtomicInteger attempts = new AtomicInteger();
            long startNanos = System.nanoTime();
            try {
                CursorWebSocketSendLoop.connectWithRetry(
                        () -> {
                            attempts.incrementAndGet();
                            throw new IOException("connection refused (test)");
                        },
                        150L,
                        extreme,
                        Long.MAX_VALUE,
                        "test-extreme-backoff");
                Assert.fail("expected LineSenderException on budget exhaustion");
            } catch (LineSenderException expected) {
                Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("failed after"));
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            Assert.assertTrue("connectWithRetry for backoff=" + extreme + " hung past 150ms budget: " + elapsedMs + "ms",
                    elapsedMs < 2_000L);
            Assert.assertTrue("connectWithRetry for backoff=" + extreme + " collapsed into 0ms spin: "
                    + attempts.get() + " attempts", attempts.get() <= 3);
        }
    }

    @Test(timeout = 30_000)
    public void testConnectWalkWithExtremeBackoffParksInsteadOfOverflowingIntoSpin() throws Exception {
        long[] extremeBackoffs = new long[]{
                Long.MAX_VALUE,
                (Long.MAX_VALUE >>> 1) + 1L
        };
        for (long extreme : extremeBackoffs) {
            TestUtils.assertMemoryLeak(() -> {
                try (CursorSendEngine engine = new CursorSendEngine(
                        temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                    AtomicInteger attempts = new AtomicInteger();
                    AtomicReference<Thread> ioThreadRef = new AtomicReference<>();
                    CountDownLatch firstAttempt = new CountDownLatch(1);
                    CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                            null, engine, 0L,
                            () -> {
                                ioThreadRef.set(Thread.currentThread());
                                attempts.incrementAndGet();
                                firstAttempt.countDown();
                                throw new IOException("connection refused (test)");
                            },
                            extreme,
                            Long.MAX_VALUE);
                    long closeMs;
                    try {
                        loop.start();
                        Assert.assertTrue(firstAttempt.await(5, TimeUnit.SECONDS));
                        await(() -> {
                            Thread t = ioThreadRef.get();
                            return t != null && t.getState() == Thread.State.TIMED_WAITING;
                        }, "I/O thread with extreme backoff=" + extreme + " did not enter TIMED_WAITING");
                        Assert.assertEquals("extreme backoff must park after attempt 1 instead of wrapping into 0ms spin",
                                1, attempts.get());
                    } finally {
                        long closeStart = System.nanoTime();
                        loop.close();
                        closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStart);
                    }
                    Assert.assertTrue("close() must wake extreme-backoff park promptly, took " + closeMs + "ms",
                            closeMs < 1_000L);
                    Assert.assertEquals("close() must not trigger attempt 2", 1, attempts.get());
                }
            });
        }
    }

    @Test(timeout = 30_000)
    public void testFailPacedShiftOverflowSaturatesAndClampsToMaxBackoff() throws Exception {
        // initial = 1L << 60, max = 250L. On strike 4 (shift = 3), raw (1L << 60) << 3 == Long.MIN_VALUE,
        // which bypassed `dose > max` and skipped pre-attempt pacing completely (0ms recycle).
        // With max = 250L, strikes 1..3 finish quickly and strike 4's pacing gap is cleanly measurable
        // (>= 200ms vs pre-fix < 5ms).
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                appendFrame(engine, (byte) 1);
                AtomicInteger nackCount = new AtomicInteger();
                AtomicLong strike4NackNanos = new AtomicLong();
                AtomicLong strike4ReconnectNanos = new AtomicLong();
                CountDownLatch strike4Reconnected = new CountDownLatch(1);

                CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                    if (nackCount.get() == 4) {
                        strike4ReconnectNanos.compareAndSet(0L, System.nanoTime());
                        strike4Reconnected.countDown();
                        // Hold idle after strike 4 reconnect so we can assert cleanly.
                        return new IdleTestClient();
                    }
                    return new ImmediateNackClient(nackCount, strike4NackNanos);
                };

                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        new ImmediateNackClient(nackCount, strike4NackNanos),
                        engine,
                        0L,
                        factory,
                        1L << 60,
                        250L,
                        DurableAckTiers.NONE,
                        0L,
                        10,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                try {
                    loop.start();
                    Assert.assertTrue("strike 4 did not complete reconnect",
                            strike4Reconnected.await(15, TimeUnit.SECONDS));
                    long strike4GapMs = TimeUnit.NANOSECONDS.toMillis(
                            strike4ReconnectNanos.get() - strike4NackNanos.get());
                    Assert.assertTrue("strike 4 (shift=3 on 1L<<60) must saturate and clamp to 250ms max backoff "
                            + "instead of shifting to Long.MIN_VALUE and recycling immediately; gap was "
                            + strike4GapMs + "ms", strike4GapMs >= 200L);
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testFailExemptPacedShiftOverflowSaturatesAndClampsToMaxBackoff() throws Exception {
        // Orderly GOING_AWAY closes enter failExemptPaced:
        // recycle 1 (level=0) is immediate; recycles 2..4 use shift=0..2; recycle 5 (level=4, shift=3)
        // shifts (1L << 60) << 3 == Long.MIN_VALUE pre-fix, skipping pacing completely.
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                appendFrame(engine, (byte) 1);
                AtomicInteger closeCount = new AtomicInteger();
                AtomicLong recycle5CloseNanos = new AtomicLong();
                AtomicLong recycle5ReconnectNanos = new AtomicLong();
                CountDownLatch recycle5Reconnected = new CountDownLatch(1);

                CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                    if (closeCount.get() == 5) {
                        recycle5ReconnectNanos.compareAndSet(0L, System.nanoTime());
                        recycle5Reconnected.countDown();
                        return new IdleTestClient();
                    }
                    return new ImmediateGoingAwayClient(closeCount, recycle5CloseNanos);
                };

                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        new ImmediateGoingAwayClient(closeCount, recycle5CloseNanos),
                        engine,
                        0L,
                        factory,
                        1L << 60,
                        250L,
                        DurableAckTiers.NONE,
                        0L,
                        10,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                try {
                    loop.start();
                    Assert.assertTrue("recycle 5 did not complete reconnect",
                            recycle5Reconnected.await(15, TimeUnit.SECONDS));
                    long recycle5GapMs = TimeUnit.NANOSECONDS.toMillis(
                            recycle5ReconnectNanos.get() - recycle5CloseNanos.get());
                    Assert.assertTrue("recycle 5 (shift=3 on 1L<<60) must saturate and clamp to 250ms max backoff "
                            + "instead of shifting to Long.MIN_VALUE; gap was " + recycle5GapMs + "ms",
                            recycle5GapMs >= 200L);
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testBackgroundDrainerExtremeBackoffParksCleanlyAndHonorsCapabilityGapBudget() throws Exception {
        // 1. Unbounded transient failure with Long.MAX_VALUE and Long.MAX_VALUE / 4
        // (Long.MAX_VALUE / 4 keeps backoffMillis + jitter positive, exercising the raw * 1_000_000L wrap).
        long[] extremeBackoffs = new long[]{
                Long.MAX_VALUE,
                Long.MAX_VALUE / 4L
        };
        for (long extreme : extremeBackoffs) {
            AtomicInteger attempts = new AtomicInteger();
            CountDownLatch firstAttempt = new CountDownLatch(1);
            BackgroundDrainer drainer = new BackgroundDrainer(
                    temp.newFolder().getAbsolutePath(),
                    SEGMENT_SIZE_BYTES,
                    Long.MAX_VALUE,
                    () -> {
                        attempts.incrementAndGet();
                        firstAttempt.countDown();
                        throw new IOException("connection refused (test)");
                    },
                    5_000L,
                    extreme,
                    Long.MAX_VALUE,
                    DurableAckTiers.NONE,
                    0L);
            Thread runner = new Thread(drainer::connectWithDurableAckRetry, "drainer-extreme-backoff");
            runner.setDaemon(true);
            runner.start();
            try {
                Assert.assertTrue(firstAttempt.await(5, TimeUnit.SECONDS));
                await(() -> runner.getState() == Thread.State.TIMED_WAITING,
                        "drainer with backoff=" + extreme + " did not enter TIMED_WAITING (overflow/wrap spin)");
                Assert.assertEquals("drainer must park after attempt 1 instead of spinning at 0ms",
                        1, attempts.get());

                long stopStart = System.nanoTime();
                drainer.requestStop();
                runner.join(5_000L);
                long stopMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStart);
                Assert.assertFalse("drainer did not stop on requestStop()", runner.isAlive());
                Assert.assertEquals(BackgroundDrainer.DrainOutcome.STOPPED, drainer.outcome());
                Assert.assertTrue("requestStop() took too long: " + stopMs + "ms", stopMs < 1_000L);
            } finally {
                drainer.requestStop();
                runner.join(2_000L);
            }
        }

        // 2. Bounded capability-gap settle budget with Long.MAX_VALUE backoff:
        // must clamp sleepMillis to the remaining 150ms budget instead of wrapping negative (0ms spin)
        // or hanging past the budget.
        AtomicInteger capGapAttempts = new AtomicInteger();
        BackgroundDrainer capGapDrainer = new BackgroundDrainer(
                temp.newFolder().getAbsolutePath(),
                SEGMENT_SIZE_BYTES,
                Long.MAX_VALUE,
                () -> {
                    capGapAttempts.incrementAndGet();
                    throw new QwpDurableAckMismatchException("localhost", 9000, DurableAckTiers.REPLICATED, null);
                },
                150L,
                Long.MAX_VALUE,
                Long.MAX_VALUE,
                DurableAckTiers.REPLICATED,
                0L);
        long startNanos = System.nanoTime();
        WebSocketClient result = capGapDrainer.connectWithDurableAckRetry();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        Assert.assertNull(result);
        Assert.assertEquals(BackgroundDrainer.DrainOutcome.FAILED, capGapDrainer.outcome());
        Assert.assertTrue("bounded capability-gap budget (150ms) with Long.MAX_VALUE backoff must sleep "
                + "the budget instead of 0ms spinning (elapsed=" + elapsedMs + "ms, attempts="
                + capGapAttempts.get() + ")", elapsedMs >= 100L && elapsedMs < 2_000L);
        Assert.assertTrue("expected bounded attempts (no 0ms spin), got " + capGapAttempts.get(),
                capGapAttempts.get() <= 4);
    }

    @Test(timeout = 30_000)
    public void testStrayIoThreadInterruptClearsAcrossRetriesPacesBackoffAndAllowsRecovery() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            TestWebSocketServer.WebSocketServerHandler ackHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    ByteBuffer bb = ByteBuffer.allocate(1 + 8 + 2).order(ByteOrder.LITTLE_ENDIAN);
                    bb.put((byte) 0x00); // STATUS_OK
                    bb.putLong(0L);
                    bb.putShort((short) 0);
                    try {
                        client.sendBinary(bb.array());
                    } catch (IOException ignored) {
                        // client may close after receiving ACK
                    }
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(ackHandler)) {
                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                try (CursorSendEngine engine = new CursorSendEngine(
                        temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                    appendFrame(engine, (byte) 42);
                    AtomicInteger attempts = new AtomicInteger();
                    AtomicLong attempt1Nanos = new AtomicLong();
                    AtomicLong attempt2Nanos = new AtomicLong();
                    AtomicBoolean attempt2SawInterrupt = new AtomicBoolean(true);

                    CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                        int n = attempts.incrementAndGet();
                        if (n == 1) {
                            attempt1Nanos.set(System.nanoTime());
                            // Simulate a custom HttpTokenProvider restoring interrupt status while
                            // throwing a retriable credential outage (running stays true).
                            Thread.currentThread().interrupt();
                            throw new QwpCredentialUnavailableException(
                                    new TokenUnavailableException("transient token refresh interrupted", true));
                        }
                        attempt2Nanos.set(System.nanoTime());
                        attempt2SawInterrupt.set(Thread.currentThread().isInterrupted());
                        if (Thread.currentThread().isInterrupted()) {
                            // Mirrors CoordinatorDiscoveryClient.askCoordinators() aborting on isInterrupted().
                            throw new IOException("request_cancelled due to sticky interrupt");
                        }
                        return connectRealClient(server.getPort());
                    };

                    CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                            null,
                            engine,
                            0L,
                            factory,
                            250L,
                            1_000L,
                            DurableAckTiers.NONE,
                            0L,
                            CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                            0L,
                            0L,
                            CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                            0L);
                    try {
                        loop.start();
                        await(() -> engine.ackedFsn() >= 0L,
                                "sender never recovered and ACKed frame after stray I/O thread interrupt");
                        Assert.assertEquals("expected exactly 2 attempts (1 failed + 1 recovered)",
                                2, attempts.get());
                        Assert.assertFalse("stray interrupt flag must be cleared before attempt 2",
                                attempt2SawInterrupt.get());
                        long gapMs = TimeUnit.NANOSECONDS.toMillis(attempt2Nanos.get() - attempt1Nanos.get());
                        Assert.assertTrue("retry backoff must park (>= 200ms) instead of 0ms spinning on stray "
                                + "interrupt; gap was " + gapMs + "ms", gapMs >= 200L);
                        Assert.assertNull("recoverable stray interrupt must not latch a terminal",
                                loop.getTerminalError());
                    } finally {
                        loop.close();
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testStrayIoThreadInterruptClearedEvenWithZeroBackoffAndAfterSuccessfulConnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                appendFrame(engine, (byte) 7);
                AtomicInteger attempts = new AtomicInteger();
                AtomicBoolean attempt2SawInterrupt = new AtomicBoolean(true);
                AtomicBoolean attempt3SawInterrupt = new AtomicBoolean(true);
                CountDownLatch attempt3Reached = new CountDownLatch(1);

                CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                    int n = attempts.incrementAndGet();
                    if (n == 1) {
                        // Zero backoff skips parkConnectWalkMillis: top-of-loop clear must still clear this.
                        Thread.currentThread().interrupt();
                        throw new IOException("transient failure with stray interrupt");
                    }
                    if (n == 2) {
                        attempt2SawInterrupt.set(Thread.currentThread().isInterrupted());
                        // Simulate a provider that restored interrupt status yet returned a token,
                        // so reconnect() returns a live client with interrupt flag set.
                        Thread.currentThread().interrupt();
                        return new DropOnceClient();
                    }
                    attempt3SawInterrupt.set(Thread.currentThread().isInterrupted());
                    attempt3Reached.countDown();
                    return new IdleTestClient();
                };

                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        null,
                        engine,
                        0L,
                        factory,
                        0L,
                        0L);
                try {
                    loop.start();
                    Assert.assertTrue("attempt 3 never ran", attempt3Reached.await(5, TimeUnit.SECONDS));
                    Assert.assertFalse("top-of-loop clear must clear stray interrupt even when backoff is 0",
                            attempt2SawInterrupt.get());
                    Assert.assertFalse("post-connect clear must prevent sticky interrupt from leaking across live client",
                            attempt3SawInterrupt.get());
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testStrayInterruptDuringFailPacedPreAttemptParkDoesNotSpinOrSkipPacing() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(
                    temp.newFolder().getAbsolutePath(), SEGMENT_SIZE_BYTES)) {
                appendFrame(engine, (byte) 1);
                AtomicInteger reconnectAttempts = new AtomicInteger();
                AtomicReference<Thread> ioThreadRef = new AtomicReference<>();
                CountDownLatch nackDelivered = new CountDownLatch(1);

                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        new SingleNackClient(nackDelivered, ioThreadRef),
                        engine,
                        0L,
                        () -> {
                            reconnectAttempts.incrementAndGet();
                            return new IdleTestClient();
                        },
                        5_000L,
                        5_000L,
                        DurableAckTiers.NONE,
                        0L,
                        10,
                        0L,
                        0L,
                        CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                        0L);
                long closeMs;
                try {
                    loop.start();
                    Assert.assertTrue("NACK was not delivered", nackDelivered.await(5, TimeUnit.SECONDS));
                    await(() -> {
                        Thread t = ioThreadRef.get();
                        return t != null && t.getState() == Thread.State.TIMED_WAITING;
                    }, "I/O thread did not enter failPaced pre-attempt pacing park");

                    // Deliver a stray interrupt to ioThread while running == true during pre-attempt pacing.
                    ioThreadRef.get().interrupt();
                    await(() -> ioThreadRef.get().getState() == Thread.State.TIMED_WAITING,
                            "I/O thread did not return to TIMED_WAITING after stray interrupt in pacing park");
                    Assert.assertEquals("stray interrupt during pacing must not skip pacing into reconnect attempt 1",
                            0, reconnectAttempts.get());
                } finally {
                    long closeStart = System.nanoTime();
                    loop.close();
                    closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStart);
                }
                Assert.assertTrue("close() must unwind pacing park promptly, took " + closeMs + "ms",
                        closeMs < 1_000L);
                Assert.assertEquals("close() must not trigger a reconnect attempt", 0, reconnectAttempts.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testOidcDeviceAuthCloseInterruptingFileTokenStoreDoesNotSpinSendLoop() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (MockOidcServer idp = new MockOidcServer((path, body, headers) -> MockOidcServer.json(200, "{}"))) {
                Path storeDir = temp.newFolder("oidc-store").toPath();
                Files.createDirectories(storeDir);
                FileTokenStore store = new FileTokenStore(storeDir, 30_000, 600_000);
                TokenStoreKey key = new TokenStoreKey(
                        "questdb",
                        idp.httpUrl("/token"),
                        idp.httpUrl("/device"),
                        "openid",
                        null,
                        false);
                // Expired access token + refresh token forces OidcDeviceAuth.getToken() into FileTokenStore.inLock().
                store.save(key, new PersistedToken(
                        "EXPIRED-ACCESS",
                        null,
                        "REFRESH-SEED",
                        System.currentTimeMillis() - 10_000L,
                        60_000L));

                CountDownLatch peerHoldsLock = new CountDownLatch(1);
                CountDownLatch releasePeerLock = new CountDownLatch(1);
                Thread peerLockHolder = new Thread(() -> store.inLock(key, () -> {
                    peerHoldsLock.countDown();
                    try {
                        releasePeerLock.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    return false;
                }), "oidc-peer-lock-holder");
                peerLockHolder.setDaemon(true);
                peerLockHolder.start();
                Assert.assertTrue("peer did not acquire FileTokenStore lock",
                        peerHoldsLock.await(5, TimeUnit.SECONDS));

                try (OidcDeviceAuth auth = OidcDeviceAuth.builder()
                        .clientId("questdb")
                        .deviceAuthorizationEndpoint(idp.httpUrl("/device"))
                        .tokenEndpoint(idp.httpUrl("/token"))
                        .scope("openid")
                        .allowInsecureTransport(true)
                        .tokenStore(store)
                        .prompt(challenge -> {
                        })
                        .build();
                     CursorSendEngine engine = new CursorSendEngine(
                             temp.newFolder("sf-slot").getAbsolutePath(), SEGMENT_SIZE_BYTES)) {

                    AtomicInteger attempts = new AtomicInteger();
                    AtomicReference<Thread> ioThreadRef = new AtomicReference<>();
                    CountDownLatch enteredGetToken = new CountDownLatch(1);
                    CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                            null,
                            engine,
                            0L,
                            () -> {
                                ioThreadRef.set(Thread.currentThread());
                                attempts.incrementAndGet();
                                enteredGetToken.countDown();
                                try {
                                    auth.getToken();
                                    throw new AssertionError("expected closed OidcDeviceAuth to fail");
                                } catch (RuntimeException e) {
                                    throw new QwpCredentialUnavailableException(e);
                                }
                            },
                            5_000L,
                            5_000L,
                            DurableAckTiers.NONE,
                            0L,
                            CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                            0L,
                            0L,
                            CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                            0L);
                    long closeMs;
                    try {
                        loop.start();
                        Assert.assertTrue("I/O thread never entered auth.getToken()",
                                enteredGetToken.await(5, TimeUnit.SECONDS));
                        await(() -> {
                            Thread t = ioThreadRef.get();
                            return t != null && t.getState() == Thread.State.WAITING;
                        }, "I/O thread did not block in FileTokenStore.inLock()");

                        // Real in-repo producer from issue #146: closing OidcDeviceAuth while Sender is
                        // still open interrupts ioThread inside FileTokenStore.inLock(), which restores
                        // the interrupt flag before throwing.
                        auth.close();

                        await(() -> ioThreadRef.get().getState() == Thread.State.TIMED_WAITING,
                                "I/O thread did not park in TIMED_WAITING after OidcDeviceAuth.close() interrupt "
                                        + "(0ms spin bug)");
                        Assert.assertEquals("loop must park for 5s backoff after attempt 1 instead of spinning at 0ms",
                                1, attempts.get());
                        Assert.assertTrue("loop must still be running under Invariant B", loop.isRunning());
                    } finally {
                        releasePeerLock.countDown();
                        long closeStart = System.nanoTime();
                        loop.close();
                        closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStart);
                        peerLockHolder.join(5_000L);
                    }
                    Assert.assertTrue("close() must unwind backoff promptly, took " + closeMs + "ms",
                            closeMs < 1_000L);
                } finally {
                    releasePeerLock.countDown();
                    peerLockHolder.join(5_000L);
                }
            }
        });
    }

    private static void appendFrame(CursorSendEngine engine, byte marker) {
        long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < 16; i++) {
                Unsafe.getUnsafe().putByte(buf + i, marker);
            }
            engine.appendBlocking(buf, 16);
        } finally {
            Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void await(Condition condition, String failureMessage) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.isTrue()) {
            if (System.nanoTime() >= deadline) {
                Assert.fail(failureMessage);
            }
            Thread.sleep(5L);
        }
    }

    private static WebSocketClient connectRealClient(int port) {
        WebSocketClient client = WebSocketClientFactory.newPlainTextInstance();
        try {
            client.setQwpMaxVersion(1);
            client.setConnectTimeout(5_000);
            client.connect("localhost", port);
            client.upgrade("/write/v4", 5_000, null);
            return client;
        } catch (Throwable e) {
            client.close();
            throw e;
        }
    }

    private static void deliverRetriableNack(WebSocketFrameHandler handler, long wireSeq, String message) {
        byte[] msgBytes = message.getBytes(StandardCharsets.UTF_8);
        int len = 1 + 8 + 2 + msgBytes.length;
        long ptr = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
        try {
            Unsafe.getUnsafe().putByte(ptr, WebSocketResponse.STATUS_WRITE_ERROR);
            Unsafe.getUnsafe().putLong(ptr + 1, wireSeq);
            Unsafe.getUnsafe().putShort(ptr + 9, (short) msgBytes.length);
            for (int i = 0; i < msgBytes.length; i++) {
                Unsafe.getUnsafe().putByte(ptr + 11 + i, msgBytes[i]);
            }
            handler.onBinaryMessage(ptr, len);
        } finally {
            Unsafe.free(ptr, len, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean isTrue() throws Exception;
    }

    private static final class DropOnceClient extends TestWebSocketClient {
        private boolean dropped;

        private DropOnceClient() {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            if (!dropped) {
                dropped = true;
                handler.onClose(1006, "connection reset");
                return true;
            }
            return false;
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private static final class IdleTestClient extends TestWebSocketClient {
        private IdleTestClient() {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            return false;
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private static final class ImmediateGoingAwayClient extends TestWebSocketClient {
        private final AtomicInteger closeCount;
        private final AtomicLong recycle5CloseNanos;
        private boolean closedOnce;

        private ImmediateGoingAwayClient(
                AtomicInteger closeCount,
                AtomicLong recycle5CloseNanos
        ) {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
            this.closeCount = closeCount;
            this.recycle5CloseNanos = recycle5CloseNanos;
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            if (!closedOnce) {
                closedOnce = true;
                int n = closeCount.incrementAndGet();
                if (n == 5) {
                    recycle5CloseNanos.set(System.nanoTime());
                }
                handler.onClose(1001, "going away");
                return true;
            }
            return false;
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private static final class ImmediateNackClient extends TestWebSocketClient {
        private final AtomicInteger nackCount;
        private final AtomicLong strike4NackNanos;
        private boolean nacked;
        private volatile int sentCount;

        private ImmediateNackClient(
                AtomicInteger nackCount,
                AtomicLong strike4NackNanos
        ) {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
            this.nackCount = nackCount;
            this.strike4NackNanos = strike4NackNanos;
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
            sentCount++;
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
            sentCount++;
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            if (!nacked && sentCount > 0) {
                nacked = true;
                int n = nackCount.incrementAndGet();
                if (n == 4) {
                    strike4NackNanos.set(System.nanoTime());
                }
                deliverRetriableNack(handler, 0L, "disk pressure");
                return true;
            }
            return false;
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private static final class SingleNackClient extends TestWebSocketClient {
        private final AtomicReference<Thread> ioThreadRef;
        private final CountDownLatch nackDelivered;
        private boolean nacked;
        private volatile int sentCount;

        private SingleNackClient(
                CountDownLatch nackDelivered,
                AtomicReference<Thread> ioThreadRef
        ) {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
            this.nackDelivered = nackDelivered;
            this.ioThreadRef = ioThreadRef;
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
            sentCount++;
        }

        @Override
        public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
            sentCount++;
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            if (!nacked && sentCount > 0) {
                nacked = true;
                ioThreadRef.set(Thread.currentThread());
                nackDelivered.countDown();
                deliverRetriableNack(handler, 0L, "disk pressure");
                return true;
            }
            return false;
        }

        @Override
        protected void ioWait(int timeout, int op) {
        }

        @Override
        protected void setupIoWait() {
        }
    }
}
