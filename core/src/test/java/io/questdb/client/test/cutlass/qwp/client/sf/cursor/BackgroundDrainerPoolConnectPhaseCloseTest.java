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
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpAuthFailedException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainer;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerPool;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.cutlass.qwp.client.sf.cursor.OrphanScanner;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.std.Files;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.tools.TestUtils;
import io.questdb.client.test.tools.TestWebSocketClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Coverage of {@link BackgroundDrainerPool#close()}'s split stop policy
 * (M11): a drainer that never started draining — still inside its
 * connect-retry loop, e.g. during a cluster outage — is stop-signaled
 * BEFORE the graceful-drain window, so {@code close()} returns in roughly
 * one stop-check park chunk (~50ms) instead of burning the full
 * {@code GRACEFUL_DRAIN_MILLIS + STOP_GRACE_MILLIS} (~3s) on a drainer
 * that cannot possibly finish.
 * <p>
 * The factory throws a plain transport-shaped {@link LineSenderException}
 * (the shape of every outage-time connect failure), which doubles this
 * test as the contract check that such failures are retried under
 * Invariant B — outcome stays PENDING while running, becomes STOPPED on
 * close, and NEVER drops a {@code .failed} sentinel.
 */
public class BackgroundDrainerPoolConnectPhaseCloseTest {

    /**
     * Well below the pool's 2.5s graceful window: generous enough for CI
     * scheduling jitter, tight enough that a regression to
     * "graceful-wait-first" (>= 2500ms) fails loudly.
     */
    private static final long CLOSE_BUDGET_MILLIS = 2_000L;
    /** Longer than the close budget: close() must not sleep a backoff out. */
    private static final long LONG_BACKOFF_MILLIS = 30_000L;
    private static final long SEGMENT_SIZE_BYTES = 16384L;
    private static final long SF_MAX_TOTAL_BYTES = 1L << 20;

    private String slotPath;

    @Before
    public void setUp() {
        slotPath = Paths.get(System.getProperty("java.io.tmpdir"),
                "qdb-pool-connect-close-" + System.nanoTime()).toString();
        assertEquals("mkdir slot dir", 0, Files.mkdir(slotPath, Files.DIR_MODE_DEFAULT));
    }

    @After
    public void tearDown() {
        rmDirRec(slotPath);
    }

    /**
     * What breaks a blocked connect reaches the drainer's thread before the
     * connect takes its marker back, or not at all: the thread goes on to
     * other work.
     */
    @Test
    public void testCancelledConnectReceivesNothingAfterItEnded() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isAction : new boolean[]{false, true}) {
                final CountDownLatch cancelling = new CountDownLatch(1);
                final CountDownLatch connecting = new CountDownLatch(1);
                final AtomicBoolean isDelivered = new AtomicBoolean();
                final AtomicBoolean isDeliveredAtTheEnd = new AtomicBoolean();
                final AtomicBoolean isEnded = new AtomicBoolean();
                final AtomicReference<Thread> runnerRef = new AtomicReference<>();
                // Holds the canceller until the connect has ended, or waits for the canceller.
                final Runnable deliverLate = () -> {
                    cancelling.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (!isEnded.get() && runnerRef.get().getState() != Thread.State.BLOCKED
                            && System.nanoTime() < deadline) {
                        Thread.yield();
                    }
                    isDelivered.set(true);
                };
                final BackgroundDrainer drainer = newDrainer(1L, new CancellableFactory() {
                    @Override
                    public WebSocketClient reconnect(CursorWebSocketSendLoop.ConnectCancellation cancellation) throws Exception {
                        if (isAction) {
                            cancellation.publishCancelAction(deliverLate);
                        } else {
                            cancellation.publishCredentialPull(Thread.currentThread());
                        }
                        connecting.countDown();
                        cancelling.await(10, TimeUnit.SECONDS);
                        if (isAction) {
                            cancellation.clearCancelAction();
                        } else {
                            cancellation.clearCredentialPull();
                        }
                        isDeliveredAtTheEnd.set(isDelivered.get());
                        isEnded.set(true);
                        throw new LineSenderException("cancelled");
                    }
                });
                final Thread runner = new Thread(drainer::connectWithDurableAckRetry, "drainer-runner") {
                    @Override
                    public void interrupt() {
                        if (!isAction) {
                            deliverLate.run();
                        }
                        super.interrupt();
                    }
                };
                runnerRef.set(runner);
                runner.setDaemon(true);
                runner.start();
                assertTrue(connecting.await(10, TimeUnit.SECONDS));
                drainer.requestStop();
                runner.join(10_000L);
                assertFalse(runner.isAlive());
                assertTrue(isDelivered.get());
                assertTrue((isAction ? "the cancel action" : "the interrupt") + " came after the connect had ended",
                        isDeliveredAtTheEnd.get());
                assertEquals(BackgroundDrainer.DrainOutcome.STOPPED, drainer.outcome());
            }
        });
    }

    /**
     * A drainer that blocks in a connect takes no notice of a flag. close()
     * breaks the connect, and whatever the broken connect fails with, here an
     * error that quarantines the slot otherwise, says nothing about the slot.
     */
    @Test
    public void testCloseBreaksABlockedConnectAndKeepsTheSlot() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            seedSlot(3);
            final CountDownLatch connecting = new CountDownLatch(1);
            final AtomicInteger attempts = new AtomicInteger();
            final CountDownLatch trafficClosed = new CountDownLatch(1);
            final BackgroundDrainer drainer = newDrainer(1L, new CancellableFactory() {
                @Override
                public WebSocketClient reconnect(CursorWebSocketSendLoop.ConnectCancellation cancellation) throws Exception {
                    attempts.incrementAndGet();
                    try (WebSocketClient client = new BlockedClient(trafficClosed::countDown)) {
                        cancellation.publish(client);
                        connecting.countDown();
                        trafficClosed.await(10, TimeUnit.SECONDS);
                        cancellation.clear();
                    }
                    throw new QwpAuthFailedException(401, "localhost", 9000);
                }
            });
            final BackgroundDrainerPool pool = new BackgroundDrainerPool(1);
            pool.submit(drainer);
            assertTrue(connecting.await(10, TimeUnit.SECONDS));

            final long startNanos = System.nanoTime();
            pool.close();
            final long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000L;

            assertTrue("close() took " + elapsedMillis + "ms", elapsedMillis < CLOSE_BUDGET_MILLIS);
            assertEquals(BackgroundDrainer.DrainOutcome.STOPPED, drainer.outcome());
            assertEquals(1, attempts.get());
            assertEquals(0L, pool.getTotalFailed());
            assertFalse(Files.exists(slotPath + "/" + OrphanScanner.FAILED_SENTINEL_NAME));
            assertTrue("the next scan must find the slot", OrphanScanner.isCandidateOrphan(slotPath));
        });
    }

    @Test
    public void testCloseStopsConnectPhaseDrainerWithoutBurningGracefulWindow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Unacked data on disk: without it run() exits SUCCESS before
            // ever entering the connect-retry loop this test needs.
            seedSlot(3);
            final CountDownLatch firstAttempt = new CountDownLatch(1);
            final AtomicInteger attempts = new AtomicInteger();
            final CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                attempts.incrementAndGet();
                firstAttempt.countDown();
                // Plain transport-shaped failure: the shape of every
                // outage-time connect error. Must be retried, never
                // quarantined.
                throw new LineSenderException(
                        "Failed to connect: all endpoints unreachable (simulated outage)");
            };
            final BackgroundDrainer drainer = newDrainer(LONG_BACKOFF_MILLIS, factory);
            final BackgroundDrainerPool pool = new BackgroundDrainerPool(1);
            pool.submit(drainer);
            assertTrue("drainer must enter its connect-retry loop",
                    firstAttempt.await(5, TimeUnit.SECONDS));

            final long startNanos = System.nanoTime();
            pool.close();
            final long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000L;

            assertTrue("close() must stop a connect-phase drainer immediately (split stop "
                            + "policy), not wait out the graceful-drain window; took "
                            + elapsedMillis + "ms with a " + LONG_BACKOFF_MILLIS
                            + "ms drainer backoff in flight",
                    elapsedMillis < CLOSE_BUDGET_MILLIS);
            assertEquals("a stop-signaled connect-phase drainer exits STOPPED (slot stays "
                            + "adoptable), never FAILED",
                    BackgroundDrainer.DrainOutcome.STOPPED, drainer.outcome());
            assertEquals("a connect-phase drainer must never have advanced ackedFsn",
                    -1L, drainer.getAckedFsn());
            assertTrue("the drainer must have attempted at least one connect sweep",
                    attempts.get() >= 1);
            assertFalse("outage-shaped connect failures must never quarantine the slot "
                            + "(.failed sentinel)",
                    Files.exists(slotPath + "/" + OrphanScanner.FAILED_SENTINEL_NAME));
        });
    }

    /**
     * What breaks the connect may fail: a transport cannot shut down its
     * traffic before its socket connects. The stop then still counts.
     */
    @Test
    public void testStopThatCannotBreakTheConnectStillStopsTheDrainer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean isAction : new boolean[]{false, true}) {
                final CountDownLatch connecting = new CountDownLatch(1);
                final AtomicInteger attempts = new AtomicInteger();
                final AtomicInteger breaks = new AtomicInteger();
                final CountDownLatch release = new CountDownLatch(1);
                final BackgroundDrainer drainer = newDrainer(LONG_BACKOFF_MILLIS, new CancellableFactory() {
                    @Override
                    public WebSocketClient reconnect(CursorWebSocketSendLoop.ConnectCancellation cancellation) throws Exception {
                        attempts.incrementAndGet();
                        try (WebSocketClient client = new BlockedClient(() -> {
                            breaks.incrementAndGet();
                            throw new IllegalStateException("could not shut down socket traffic");
                        })) {
                            if (isAction) {
                                cancellation.publishCancelAction(() -> {
                                    breaks.incrementAndGet();
                                    throw new StackOverflowError();
                                });
                            } else {
                                cancellation.publish(client);
                            }
                            connecting.countDown();
                            release.await(10, TimeUnit.SECONDS);
                            cancellation.clearCancelAction();
                            cancellation.clear();
                        }
                        throw new LineSenderException("connect timed out");
                    }
                });
                final Thread runner = new Thread(drainer::connectWithDurableAckRetry, "drainer-runner");
                runner.setDaemon(true);
                runner.start();
                try {
                    assertTrue(connecting.await(10, TimeUnit.SECONDS));
                    drainer.requestStop();
                } finally {
                    release.countDown();
                }
                runner.join(10_000L);
                assertFalse(runner.isAlive());
                assertEquals(1, breaks.get());
                assertEquals(BackgroundDrainer.DrainOutcome.STOPPED, drainer.outcome());
                assertEquals(1, attempts.get());
            }
        });
    }

    private BackgroundDrainer newDrainer(long backoffMillis, CursorWebSocketSendLoop.ReconnectFactory factory) {
        return new BackgroundDrainer(
                slotPath,
                SEGMENT_SIZE_BYTES,
                SF_MAX_TOTAL_BYTES,
                factory,
                /* reconnectMaxDurationMillis */ 60_000L,
                /* reconnectInitialBackoffMillis */ backoffMillis,
                /* reconnectMaxBackoffMillis */ backoffMillis,
                /* durableAckTiers */ DurableAckTiers.NONE,
                /* durableAckKeepaliveIntervalMillis */ 0L);
    }

    /**
     * Seeds {@code frames} frames and returns nothing the test needs beyond
     * the on-disk unacked state; mirrors
     * {@code BackgroundDrainerTransportOutageRecoveryTest.seedSlot}.
     */
    private void seedSlot(int frames) {
        try (CursorSendEngine engine = new CursorSendEngine(slotPath, SEGMENT_SIZE_BYTES)) {
            long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try {
                byte[] payload = "frame-bytes-padd".getBytes(StandardCharsets.US_ASCII);
                for (int i = 0; i < payload.length; i++) {
                    Unsafe.getUnsafe().putByte(buf + i, payload[i]);
                }
                for (int i = 0; i < frames; i++) {
                    engine.appendBlocking(buf, 16);
                }
            } finally {
                Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    private static void rmDirRec(String dir) {
        if (dir == null || !Files.exists(dir)) return;
        long find = Files.findFirst(dir);
        if (find > 0) {
            try {
                int rc = 1;
                while (rc > 0) {
                    String name = Files.utf8ToString(Files.findName(find));
                    if (name != null && !".".equals(name) && !"..".equals(name)) {
                        String child = dir + "/" + name;
                        if (!Files.remove(child)) rmDirRec(child);
                    }
                    rc = Files.findNext(find);
                }
            } finally {
                Files.findClose(find);
            }
        }
        Files.remove(dir);
    }

    private static final class BlockedClient extends TestWebSocketClient {
        private final Runnable onCloseTraffic;

        private BlockedClient(Runnable onCloseTraffic) {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
            this.onCloseTraffic = onCloseTraffic;
        }

        @Override
        public void closeTraffic() {
            onCloseTraffic.run();
        }

        @Override
        protected void ioWait(int timeout, int op) {
            throw new UnsupportedOperationException("stub: no socket");
        }

        @Override
        protected void setupIoWait() {
        }
    }

    private abstract static class CancellableFactory implements CursorWebSocketSendLoop.ReconnectFactory {
        @Override
        public WebSocketClient reconnect() {
            throw new AssertionError("the drainer must pass a cancellation handle");
        }
    }
}
