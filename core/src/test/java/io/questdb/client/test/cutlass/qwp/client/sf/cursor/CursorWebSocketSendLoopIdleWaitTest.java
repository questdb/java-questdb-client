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
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketFrameHandler;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.std.Files;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.tools.TestUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The I/O loop must not poll while idle: with nothing to send and nothing on
 * the wire it blocks in the transport's doorbell-aware wait, and a producer
 * publish (or close()) is what brings it back. The fake transport here blocks
 * for real, so a loop that still polled would either spin the receive counter
 * or hang close().
 */
public class CursorWebSocketSendLoopIdleWaitTest {
    private String tmpDir;

    @Before
    public void setUp() {
        tmpDir = Paths.get(System.getProperty("java.io.tmpdir"),
                "qdb-cursor-idle-" + System.nanoTime()).toString();
        assertEquals(0, Files.mkdir(tmpDir, Files.DIR_MODE_DEFAULT));
    }

    @After
    public void tearDown() {
        if (tmpDir == null) return;
        TestUtils.removeTmpDirRec(tmpDir);
    }

    @Test
    public void testIdleLoopBlocksAndPublishWakesIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.NONE,
                        CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                try {
                    loop.start();

                    // Idle: a polling loop would rack up thousands of receive
                    // attempts in 500 ms; a blocking one makes a handful at most.
                    Thread.sleep(500);
                    int idleReceives = client.receiveAttempts.get();
                    assertTrue("idle loop polled the socket " + idleReceives + " times", idleReceives <= 5);
                    assertTrue("idle loop never blocked in the transport wait", client.waits.get() >= 1);

                    // Publish: the engine rings the doorbell and the frame goes
                    // out promptly, without any timer involved (the wait has no
                    // timeout -- keepalives are off).
                    long t0 = System.nanoTime();
                    appendFrame(engine);
                    long deadline = t0 + TimeUnit.SECONDS.toNanos(5);
                    while (client.sentFrames.get() < 1 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals("frame was not sent after publish", 1, client.sentFrames.get());
                    long latencyMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    assertTrue("publish-to-send took " + latencyMillis + " ms", latencyMillis < 500);

                    // Idle again: still no polling.
                    int before = client.receiveAttempts.get();
                    Thread.sleep(300);
                    assertTrue("loop resumed polling after a send", client.receiveAttempts.get() - before <= 5);
                } finally {
                    // close() must ring the doorbell: the thread is blocked
                    // without a timeout, so without the wake this would hang.
                    long t0 = System.nanoTime();
                    loop.close();
                    long closeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    assertTrue("close() took " + closeMillis + " ms", closeMillis < 2_000);
                }
            }
        });
    }

    /**
     * Regression: a reconnect rewinds the send cursor from inside the I/O
     * thread. That creates sendable work that no producer publish and no
     * inbound byte will ever announce, so the loop must not block on it. Here
     * the first transport's send throws, so the iteration did no work at all;
     * the replay must reach the replacement transport with the producer idle.
     */
    @Test
    public void testReplayAfterReconnectIsNotStrandedByIdleWait() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient first = new BlockingDoorbellClient();
                first.failFirstSend = true;
                BlockingDoorbellClient replacement = new BlockingDoorbellClient();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        first, engine, 0L,
                        () -> replacement,
                        1L, 10L,
                        DurableAckTiers.NONE,
                        CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                try {
                    loop.start();
                    appendFrame(engine);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (replacement.sentFrames.get() < 1 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals("frame must be replayed on the replacement transport", 1, replacement.sentFrames.get());
                    assertEquals("original transport never completed a send", 0, first.sentFrames.get());
                } finally {
                    loop.close();
                }
            }
        });
    }

    /**
     * Same stranding through the PING path: in durable-ack mode the loop PINGs
     * while OKs await durable confirmation (steps 3/4), and a PING that throws
     * reconnects and rewinds the cursor AFTER the iteration consumed
     * recycledThisIteration. Step 5 must not block on that rewound cursor.
     */
    @Test
    public void testReplayAfterPingFailureIsNotStrandedByIdleWait() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient first = new BlockingDoorbellClient();
                first.deliverOkWithPendingTable = true;
                first.failPing = true;
                BlockingDoorbellClient replacement = new BlockingDoorbellClient();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        first, engine, 0L,
                        () -> replacement,
                        1L, 10L,
                        DurableAckTiers.REPLICATED,
                        CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                try {
                    loop.start();
                    appendFrame(engine);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (first.pingAttempts.get() == 0 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertTrue("durable-ack PING never attempted", first.pingAttempts.get() > 0);
                    while (replacement.sentFrames.get() < 1 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals("frame must be replayed on the replacement transport after the PING failure",
                            1, replacement.sentFrames.get());
                } finally {
                    loop.close();
                }
            }
        });
    }

    /**
     * A batch never outgrows the byte cap: it ends before the frame that
     * would not fit, so the ACK side gets a turn per cap's worth of bytes
     * and the buffer is never grown towards its maximum by a backlog.
     */
    @Test
    public void testBurstIsSplitAtBatchByteCap() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 1 << 20)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                final int frames = 16;
                final int payloadLen = 8192;
                final int wireLen = payloadLen + 8; // 2-byte header + 16-bit length + 4-byte mask key
                int framesPerWrite = client.batchByteCap() / wireLen;
                assertTrue("test needs several frames per write", framesPerWrite > 1 && framesPerWrite < frames);
                publishBurstToHeldLoop(engine, client, 0, frames, payloadLen);
                assertEquals("batches must be cut at the batch byte cap",
                        (frames + framesPerWrite - 1) / framesPerWrite, client.writes.get());
            }
        });
    }

    /**
     * The byte cap is fixed, not the send buffer's live capacity: a frame
     * larger than the cap goes out alone and grows the buffer, and the burst
     * behind it is still cut at the cap. A cap that followed the grown buffer
     * would let the burst ride along in one or two writes, widening the
     * ACK-fairness window for the rest of the connection.
     */
    @Test
    public void testBatchByteCapDoesNotFollowSendBufferGrowth() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 1 << 20)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                final int leadPayloadLen = 200 * 1024;
                final int frames = 32;
                final int payloadLen = 8192 - 8; // wire frame of exactly 8 KiB
                int framesPerWrite = client.batchByteCap() / (payloadLen + 8);
                assertEquals("test assumes eight 8 KiB frames per 64 KiB cap", 8, framesPerWrite);
                publishBurstToHeldLoop(engine, client, leadPayloadLen, frames, payloadLen);
                assertTrue("the lead frame must have grown the send buffer past the cap",
                        client.maxBufferCapacity > client.batchByteCap());
                assertEquals("lead frame alone, then the burst cut at the fixed cap",
                        1 + frames / framesPerWrite, client.writes.get());
            }
        });
    }

    /**
     * Frames already published when the loop reaches them share one socket
     * write, instead of costing a send() (plus an EAGAIN recv()) each.
     */
    @Test
    public void testBurstOfPublishedFramesGoesOutInOneWrite() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                publishBurstToHeldLoop(engine, client, 0, 8, 16);
                assertEquals("8 published frames must share one write", 1, client.writes.get());
            }
        });
    }

    /**
     * The publish hook rings the doorbell only while the I/O thread is parked
     * (or committing to park). A loop that is busy -- here, inside the
     * transport's receive -- picks the frames up on its next iteration, so a
     * burst of publishes must not cost one wake syscall each.
     */
    @Test
    public void testBusyLoopIsNotWokenPerPublish() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                // Hold the very first receive: the loop is busy from its first
                // iteration and never reaches the idle wait before the burst.
                CountDownLatch gate = new CountDownLatch(1);
                client.receiveGate = gate;
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.NONE,
                        CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                try {
                    loop.start();
                    assertTrue("loop never entered the held receive", client.receiveHeld.await(5, TimeUnit.SECONDS));
                    int wakesBefore = client.wakes.get();
                    final int frames = 200;
                    for (int i = 0; i < frames; i++) {
                        appendFrame(engine);
                    }
                    int wakes = client.wakes.get() - wakesBefore;
                    assertEquals("busy loop was rung " + wakes + " times for " + frames + " publishes", 0, wakes);
                    gate.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (client.sentFrames.get() < frames && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals("frames published to a busy loop were not all sent", frames, client.sentFrames.get());
                } finally {
                    gate.countDown();
                    loop.close();
                }
            }
        });
    }

    /**
     * The idle decision re-checks the engine's publish stamp after committing
     * to park: a publish that lands after trySendBatch found nothing but before
     * ioParked is set rings no doorbell, so without the re-check the loop
     * would block on an untimed wait with the frame stranded behind it. The
     * transport's receive, which runs inside that window, is gated so the
     * publish lands exactly there.
     */
    @Test
    public void testPublishInsideIdleDecisionWindowIsNotStranded() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                CountDownLatch gate = new CountDownLatch(1);
                client.receiveGate = gate;
                client.gateInIdleWindow = true;
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.NONE,
                        CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                try {
                    loop.start();
                    appendFrame(engine);
                    assertTrue("loop never reached the idle-decision window",
                            client.receiveHeld.await(5, TimeUnit.SECONDS));
                    assertEquals(1, client.sentFrames.get());
                    // The loop is between trySendBatch (found nothing) and the
                    // park decision: this publish rings no doorbell.
                    int wakesBefore = client.wakes.get();
                    appendFrame(engine);
                    assertEquals("publish to a non-parked loop must not ring", 0, client.wakes.get() - wakesBefore);
                    gate.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (client.sentFrames.get() < 2 && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals("frame published inside the idle-decision window was stranded",
                            2, client.sentFrames.get());
                } finally {
                    gate.countDown();
                    loop.close();
                }
            }
        });
    }

    @Test
    public void testComputeIdleTimeoutMillisExactBoundaries() {
        // Neither keepalive active -> -1 (no timeout).
        assertEquals(-1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, false, 0L, false, 0L));
        assertEquals(-1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(-1L, true, -1L, true, 0L));
        assertEquals(-1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, true, 0L, true, 0L));
        // Durable-ack mode with disabled durable keepalive does not override active idle keepalive.
        assertEquals(50, CursorWebSocketSendLoop.computeIdleTimeoutMillis(50_000_000L, true, 0L, true, 0L));
        // Durable-ack mode with 1 ns interval rounds up to 1 ms (kills > 1L mutation).
        assertEquals(1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, true, 1L, true, 0L));
        // Durable-ack mode with empty pendingDurable and disabled idle keepalive -> -1.
        assertEquals(-1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, true, 1_000_000_000L, false, 5_000_000_000L));
        // Non-durable-ack mode ignores durableAckKeepaliveIntervalNanos even if pending flag were true.
        assertEquals(-1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, false, 1_000_000_000L, true, 0L));

        // Expired (remainingNanos <= 0) -> 0.
        assertEquals(0, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1_000_000L, false, 0L, false, 1_000_000L));
        assertEquals(0, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1_000_000L, false, 0L, false, 1_000_001L));
        assertEquals(0, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1_000_000L, false, 0L, false, 10_000_000L));
        assertEquals(0, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1L, false, 0L, false, Long.MAX_VALUE));

        // Exact ceiling division: (0, 1ms] -> 1, (1ms, 2ms] -> 2, exact multiples do not over-round.
        assertEquals(1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1L, false, 0L, false, 0L));
        assertEquals(1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(999_999L, false, 0L, false, 0L));
        assertEquals(1, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1_000_000L, false, 0L, false, 0L));
        assertEquals(2, CursorWebSocketSendLoop.computeIdleTimeoutMillis(1_000_001L, false, 0L, false, 0L));
        assertEquals(50, CursorWebSocketSendLoop.computeIdleTimeoutMillis(50_000_000L, false, 0L, false, 0L));
        assertEquals(50, CursorWebSocketSendLoop.computeIdleTimeoutMillis(50_000_000L, false, 0L, false, 999_999L));
        assertEquals(49, CursorWebSocketSendLoop.computeIdleTimeoutMillis(50_000_000L, false, 0L, false, 1_000_000L));

        // Integer.MAX_VALUE boundary.
        long maxIntMinusOneMsNanos = ((long) Integer.MAX_VALUE - 1L) * 1_000_000L;
        long maxIntMsNanos = (long) Integer.MAX_VALUE * 1_000_000L;
        assertEquals(Integer.MAX_VALUE - 1,
                CursorWebSocketSendLoop.computeIdleTimeoutMillis(maxIntMinusOneMsNanos, false, 0L, false, 0L));
        assertEquals(Integer.MAX_VALUE,
                CursorWebSocketSendLoop.computeIdleTimeoutMillis(maxIntMinusOneMsNanos + 1L, false, 0L, false, 0L));
        assertEquals(Integer.MAX_VALUE,
                CursorWebSocketSendLoop.computeIdleTimeoutMillis(maxIntMsNanos, false, 0L, false, 0L));
        assertEquals(Integer.MAX_VALUE,
                CursorWebSocketSendLoop.computeIdleTimeoutMillis(maxIntMsNanos + 1L, false, 0L, false, 0L));

        // Saturated Long.MAX_VALUE across the old overflow window (0 <= sinceLast < 1 ms) and backward skew.
        long[] elapsedSamples = {Long.MIN_VALUE, -1_000L, 0L, 1L, 500_000L, 999_998L, 999_999L, 1_000_000L};
        for (int i = 0; i < elapsedSamples.length; i++) {
            long sinceLast = elapsedSamples[i];
            assertEquals("idle saturated mismatch at sinceLast=" + sinceLast, Integer.MAX_VALUE,
                    CursorWebSocketSendLoop.computeIdleTimeoutMillis(Long.MAX_VALUE, false, 0L, false, sinceLast));
            assertEquals("durable saturated mismatch at sinceLast=" + sinceLast, Integer.MAX_VALUE,
                    CursorWebSocketSendLoop.computeIdleTimeoutMillis(0L, true, Long.MAX_VALUE, true, sinceLast));
        }

        // Backward clock skew on finite interval clamps sinceLastNanos to 0 rather than inflating remainingNanos.
        assertEquals(50, CursorWebSocketSendLoop.computeIdleTimeoutMillis(50_000_000L, false, 0L, false, -10_000_000L));

        // Both active: shorter timer wins in both directions.
        assertEquals(250, CursorWebSocketSendLoop.computeIdleTimeoutMillis(
                Long.MAX_VALUE, true, 250_000_000L, true, 0L));
        assertEquals(250, CursorWebSocketSendLoop.computeIdleTimeoutMillis(
                250_000_000L, true, Long.MAX_VALUE, true, 0L));
    }

    @Test
    public void testIdleTimeoutClampsSaturatedDurableAckKeepaliveToIntegerMaxValue() throws Exception {
        // Before any pending durable ACK, durable keepalive is dormant (-1); once pending, clamps to Integer.MAX_VALUE.
        runDurableAckIdleTimeoutCase(tmpDir, 0L, Long.MAX_VALUE, -1, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    @Test
    public void testIdleTimeoutClampsSaturatedKeepaliveIntervalToIntegerMaxValue() throws Exception {
        long[] saturatedIntervals = {
                Long.MAX_VALUE / 1_000_000L + 1L,
                Long.MAX_VALUE
        };
        for (int i = 0; i < saturatedIntervals.length; i++) {
            final long intervalMillis = saturatedIntervals[i];
            final String slotDir = tmpDir + "/sat-ka-" + i;
            assertEquals(0, Files.mkdir(slotDir, Files.DIR_MODE_DEFAULT));
            try {
                TestUtils.assertMemoryLeak(() -> {
                    try (CursorSendEngine engine = new CursorSendEngine(slotDir, 16_384)) {
                        BlockingDoorbellClient client = new BlockingDoorbellClient();
                        CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                                client, engine, 0L,
                                BlockingDoorbellClient::new,
                                100L, 1_000L,
                                DurableAckTiers.NONE,
                                0L,
                                CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                        loop.setKeepaliveIntervalMillis(intervalMillis);
                        long closeMillis;
                        try {
                            loop.start();
                            assertTrue("loop never parked on idle wait",
                                    client.firstWaitEntered.await(5, TimeUnit.SECONDS));
                            assertTrue("expected at least one recorded timeout", !client.recordedTimeouts.isEmpty());
                            int timeout = client.recordedTimeouts.get(0);
                            assertEquals("saturated keepalive_interval_millis=" + intervalMillis
                                    + " must clamp to Integer.MAX_VALUE", Integer.MAX_VALUE, timeout);
                            assertEquals(0, client.pingAttempts.get());
                        } finally {
                            long t0 = System.nanoTime();
                            loop.close();
                            closeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                        }
                        assertTrue("close() took " + closeMillis + " ms", closeMillis < 2_000);
                    }
                });
            } finally {
                TestUtils.removeTmpDirRec(slotDir);
            }
        }
    }

    @Test
    public void testIdleTimeoutDecreasesAfterMidIntervalWake() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16_384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.NONE,
                        0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                loop.setKeepaliveIntervalMillis(5_000L);
                try {
                    loop.start();
                    assertTrue("loop never entered first idle wait",
                            client.firstWaitEntered.await(5, TimeUnit.SECONDS));
                    Thread.sleep(60);
                    loop.wakeIo();
                    assertTrue("loop never entered second idle wait after wake",
                            client.secondWaitEntered.await(5, TimeUnit.SECONDS));
                    int secondTimeout = client.recordedTimeouts.get(1);
                    assertTrue("remaining timeout must decrease after elapsed time, got " + secondTimeout,
                            secondTimeout >= 0 && secondTimeout < 5_000);
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test
    public void testIdleTimeoutReturnsNoTimeoutWhenKeepaliveDisabledWithMinValue() throws Exception {
        runDurableAckIdleTimeoutCase(tmpDir, Long.MIN_VALUE, Long.MIN_VALUE, -1, -1, -1);
    }

    @Test
    public void testIdleTimeoutRoundsPositiveKeepaliveAndDeliversPing() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(tmpDir, 16_384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.NONE,
                        0L,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                loop.setKeepaliveIntervalMillis(100L);
                try {
                    loop.start();
                    assertTrue("loop never parked on idle wait",
                            client.firstWaitEntered.await(5, TimeUnit.SECONDS));
                    int timeout = client.recordedTimeouts.get(0);
                    assertTrue("expected timeout in [0, 100], got " + timeout, timeout >= 0 && timeout <= 100);
                    assertTrue("expected keepalive PING to fire",
                            client.pingAttempted.await(5, TimeUnit.SECONDS));
                } finally {
                    loop.close();
                }
            }
        });
    }

    @Test
    public void testIdleTimeoutSelectsShorterTimerWhenOtherKeepaliveSaturates() throws Exception {
        long[][] pairs = {
                {Long.MAX_VALUE, 500L},
                {500L, Long.MAX_VALUE}
        };
        for (int i = 0; i < pairs.length; i++) {
            final long idleKa = pairs[i][0];
            final long durableKa = pairs[i][1];
            final int expectedPrePending = idleKa == Long.MAX_VALUE ? Integer.MAX_VALUE : -2;
            final String slotDir = tmpDir + "/short-ka-" + i;
            assertEquals(0, Files.mkdir(slotDir, Files.DIR_MODE_DEFAULT));
            try {
                runDurableAckIdleTimeoutCase(slotDir, idleKa, durableKa, expectedPrePending, 0, 500);
            } finally {
                TestUtils.removeTmpDirRec(slotDir);
            }
        }
    }

    private static void appendFrame(CursorSendEngine engine) {
        long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
        try {
            byte[] payload = "frame-bytes-padd".getBytes(StandardCharsets.US_ASCII);
            for (int i = 0; i < payload.length; i++) {
                Unsafe.getUnsafe().putByte(buf + i, payload[i]);
            }
            engine.appendBlocking(buf, 16);
        } finally {
            Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void appendZeroFrame(CursorSendEngine engine, int len) {
        long buf = Unsafe.calloc(len, MemoryTag.NATIVE_DEFAULT);
        try {
            engine.appendBlocking(buf, len);
        } finally {
            Unsafe.free(buf, len, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Holds the loop in its first receive, publishes the frames (behind one
     * lead frame of leadPayloadLen bytes when that is positive), releases it
     * and waits until the loop has counted them all as sent.
     */
    private static void publishBurstToHeldLoop(
            CursorSendEngine engine, BlockingDoorbellClient client, int leadPayloadLen, int frames, int payloadLen
    ) throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        client.receiveGate = gate;
        CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                client, engine, 0L,
                BlockingDoorbellClient::new,
                100L, 1_000L,
                DurableAckTiers.NONE,
                CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
        try {
            loop.start();
            assertTrue("loop never entered the held receive", client.receiveHeld.await(5, TimeUnit.SECONDS));
            int total = frames;
            if (leadPayloadLen > 0) {
                appendZeroFrame(engine, leadPayloadLen);
                total++;
            }
            for (int i = 0; i < frames; i++) {
                appendZeroFrame(engine, payloadLen);
            }
            gate.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (loop.getTotalFramesSent() < total && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals("not every published frame was sent", total, loop.getTotalFramesSent());
            assertEquals(total, client.sentFrames.get());
        } finally {
            gate.countDown();
            loop.close();
        }
    }

    private static void runDurableAckIdleTimeoutCase(
            String slotDir,
            long idleKeepaliveMillis,
            long durableKeepaliveMillis,
            int expectedPrePendingTimeout,
            int minPostPendingTimeout,
            int maxPostPendingTimeout
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (CursorSendEngine engine = new CursorSendEngine(slotDir, 16_384)) {
                BlockingDoorbellClient client = new BlockingDoorbellClient();
                client.deliverOkWithPendingTable = true;
                CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                        client, engine, 0L,
                        BlockingDoorbellClient::new,
                        100L, 1_000L,
                        DurableAckTiers.REPLICATED,
                        durableKeepaliveMillis,
                        CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS);
                loop.setKeepaliveIntervalMillis(idleKeepaliveMillis);
                try {
                    loop.start();
                    assertTrue("loop never entered initial idle wait",
                            client.firstWaitEntered.await(5, TimeUnit.SECONDS));
                    if (expectedPrePendingTimeout != -2) {
                        assertEquals("unexpected pre-pending idle timeout",
                                expectedPrePendingTimeout, client.recordedTimeouts.get(0).intValue());
                    }
                    appendFrame(engine);
                    assertTrue("OK with pending durable table never delivered",
                            client.okDeliveredLatch.await(5, TimeUnit.SECONDS));
                    assertTrue("loop never parked after pending durable ACK",
                            client.waitAfterOkEntered.await(5, TimeUnit.SECONDS));
                    int timeout = client.firstTimeoutAfterOk.get();
                    assertTrue("expected post-OK timeout in [" + minPostPendingTimeout + ", "
                                    + maxPostPendingTimeout + "], got " + timeout,
                            timeout >= minPostPendingTimeout && timeout <= maxPostPendingTimeout);
                    if (minPostPendingTimeout == Integer.MAX_VALUE || minPostPendingTimeout == -1) {
                        assertEquals(0, client.pingAttempts.get());
                    }
                } finally {
                    loop.close();
                }
            }
        });
    }

    /**
     * A transport whose idle wait really blocks (no bounded park), like the
     * real one, with a stateful doorbell.
     */
    private static final class BlockingDoorbellClient extends WebSocketClient {
        final AtomicInteger firstTimeoutAfterOk = new AtomicInteger(Integer.MIN_VALUE);
        final CountDownLatch firstWaitEntered = new CountDownLatch(1);
        final CountDownLatch okDeliveredLatch = new CountDownLatch(1);
        final CountDownLatch pingAttempted = new CountDownLatch(1);
        final AtomicInteger pingAttempts = new AtomicInteger();
        final AtomicInteger receiveAttempts = new AtomicInteger();
        // Counted down once the receive below is held at receiveGate.
        final CountDownLatch receiveHeld = new CountDownLatch(1);
        final CopyOnWriteArrayList<Integer> recordedTimeouts = new CopyOnWriteArrayList<>();
        final CountDownLatch secondWaitEntered = new CountDownLatch(2);
        final AtomicInteger sentFrames = new AtomicInteger();
        final CountDownLatch waitAfterOkEntered = new CountDownLatch(1);
        final AtomicInteger waits = new AtomicInteger();
        final AtomicInteger wakes = new AtomicInteger();
        final AtomicInteger writes = new AtomicInteger();
        // Answer the first sent frame with a STATUS_OK naming one table, so a
        // durable-ack loop has a pending entry and starts PINGing.
        volatile boolean deliverOkWithPendingTable;
        volatile boolean failFirstSend;
        volatile boolean failPing;
        volatile boolean gateInIdleWindow;
        // Largest send buffer capacity seen at a flush.
        volatile int maxBufferCapacity;
        // One-shot: the receive that takes the gate blocks on it (5 s cap).
        // Plain: the very first receive. gateInIdleWindow: the second
        // receive after the first send, i.e. the one that runs after
        // trySendBatch found nothing and before the park decision.
        volatile CountDownLatch receiveGate;
        private final Semaphore doorbell = new Semaphore(0);
        private volatile boolean okDelivered;
        private int receivesSinceSend;

        BlockingDoorbellClient() {
            super(DefaultHttpClientConfiguration.INSTANCE, PlainSocketFactory.INSTANCE);
        }

        @Override
        public boolean awaitReadableOrWake(int timeoutMillis) {
            recordedTimeouts.add(timeoutMillis);
            if (okDelivered) {
                firstTimeoutAfterOk.compareAndSet(Integer.MIN_VALUE, timeoutMillis);
                waitAfterOkEntered.countDown();
            }
            waits.incrementAndGet();
            firstWaitEntered.countDown();
            secondWaitEntered.countDown();
            try {
                if (timeoutMillis < 0) {
                    doorbell.acquire();
                    doorbell.drainPermits();
                    return true;
                }
                boolean woken = doorbell.tryAcquire(timeoutMillis, TimeUnit.MILLISECONDS);
                doorbell.drainPermits();
                return woken;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        @Override
        public void wake() {
            wakes.incrementAndGet();
            doorbell.release();
        }

        @Override
        public void batchAppendBinary(long dataPtr, int length) {
            if (failFirstSend) {
                failFirstSend = false;
                throw new HttpClientException("peer disconnect [errno=104]");
            }
            // Through the real send buffer, so a large frame grows it.
            getSendBuffer().appendMaskedBinaryFrame(dataPtr, length);
            sentFrames.incrementAndGet();
            receivesSinceSend = 0;
        }

        // One socket write per flush, like the real client.
        @Override
        public void batchFlush() {
            writes.incrementAndGet();
            maxBufferCapacity = Math.max(maxBufferCapacity, getSendBuffer().getCapacity());
            getSendBuffer().reset();
        }

        @Override
        public void sendPing() {
            pingAttempts.incrementAndGet();
            pingAttempted.countDown();
            if (failPing) {
                throw new HttpClientException("timed out [errno=11]");
            }
        }

        @Override
        public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
            receiveAttempts.incrementAndGet();
            receivesSinceSend++;
            CountDownLatch gate = receiveGate;
            if (gate != null && (!gateInIdleWindow || (sentFrames.get() == 1 && receivesSinceSend == 2))) {
                receiveGate = null;
                receiveHeld.countDown();
                try {
                    gate.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (deliverOkWithPendingTable && !okDelivered && sentFrames.get() > 0) {
                okDelivered = true;
                // STATUS_OK | sequence 0 | tableCount 1 | nameLen 1 't' seqTxn 1
                int len = 1 + 8 + 2 + 2 + 1 + 8;
                long p = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
                try {
                    Unsafe.getUnsafe().putByte(p, (byte) 0);
                    Unsafe.getUnsafe().putLong(p + 1, 0L);
                    Unsafe.getUnsafe().putShort(p + 9, (short) 1);
                    Unsafe.getUnsafe().putShort(p + 11, (short) 1);
                    Unsafe.getUnsafe().putByte(p + 13, (byte) 't');
                    Unsafe.getUnsafe().putLong(p + 14, 1L);
                    handler.onBinaryMessage(p, len);
                } finally {
                    Unsafe.free(p, len, MemoryTag.NATIVE_DEFAULT);
                }
                okDeliveredLatch.countDown();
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
