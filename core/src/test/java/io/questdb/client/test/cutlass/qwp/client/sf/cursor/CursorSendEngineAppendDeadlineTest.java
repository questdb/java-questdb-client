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

import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.std.Files;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.cutlass.qwp.client.QwpWireTestUtils;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class CursorSendEngineAppendDeadlineTest {

    private static final int PAYLOAD_LEN = 600;
    private static final long SEGMENT_BYTES = 1024L;
    private static final long TWO_SEGMENTS_BYTES = 2 * SEGMENT_BYTES;

    @Test(timeout = 30_000)
    public void testAppendBlockingWithLongMaxValueDeadlineWaitsUntilSpaceFreed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long payload = Unsafe.calloc(PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
            boolean isProducerStopped = true;
            try (CursorSendEngine engine = new CursorSendEngine(
                    null, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, Long.MAX_VALUE)) {
                Assert.assertEquals(0L, engine.appendBlocking(payload, PAYLOAD_LEN));
                Assert.assertEquals(1L, engine.appendBlocking(payload, PAYLOAD_LEN));

                AtomicLong resultFsn = new AtomicLong(-1L);
                AtomicReference<Throwable> failure = new AtomicReference<>();
                CountDownLatch done = new CountDownLatch(1);
                Thread producer = new Thread(() -> {
                    try {
                        resultFsn.set(engine.appendBlocking(payload, PAYLOAD_LEN));
                    } catch (Throwable t) {
                        failure.set(t);
                    } finally {
                        done.countDown();
                    }
                }, "test-append-max-deadline");
                isProducerStopped = false;
                producer.start();
                try {
                    long stallDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (engine.getTotalBackpressureStalls() < 1 && System.nanoTime() < stallDeadline) {
                        Thread.sleep(1);
                    }
                    Assert.assertEquals("producer never entered backpressure stall", 1L, engine.getTotalBackpressureStalls());
                    // Before the fix, System.nanoTime() + Long.MAX_VALUE wrapped negative and threw immediately.
                    boolean isDone = done.await(150, TimeUnit.MILLISECONDS);
                    Assert.assertFalse("appendBlocking with Long.MAX_VALUE deadline threw prematurely: " + failure.get(),
                            isDone);
                    Assert.assertNull(failure.get());

                    Assert.assertTrue(engine.acknowledge(0L));
                    Assert.assertTrue("producer did not unblock after ACK freed segment", done.await(5, TimeUnit.SECONDS));
                    Assert.assertNull("unexpected failure after ACK", failure.get());
                    Assert.assertEquals(2L, resultFsn.get());
                } finally {
                    engine.acknowledge(1L);
                    producer.join(5_000);
                    isProducerStopped = !producer.isAlive();
                }
                Assert.assertTrue("producer thread did not exit before teardown", isProducerStopped);
            } finally {
                if (isProducerStopped) {
                    Unsafe.free(payload, PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testAppendBlockingWithShortDeadlineThrowsAfterDeadlineExpires() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long payload = Unsafe.calloc(PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
            long deadlineNanos = TimeUnit.MILLISECONDS.toNanos(60L);
            try (CursorSendEngine engine = new CursorSendEngine(
                    null, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, deadlineNanos)) {
                Assert.assertEquals(0L, engine.appendBlocking(payload, PAYLOAD_LEN));
                Assert.assertEquals(1L, engine.appendBlocking(payload, PAYLOAD_LEN));

                long startNanos = System.nanoTime();
                try {
                    engine.appendBlocking(payload, PAYLOAD_LEN);
                    Assert.fail("expected LineSenderException after 60 ms deadline");
                } catch (LineSenderException e) {
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    TestUtils.assertContains(e.getMessage(), "cursor ring backpressured for 60 ms");
                    Assert.assertTrue("threw too early: " + elapsedMillis + " ms", elapsedMillis >= 40L);
                    Assert.assertEquals(1L, engine.getTotalBackpressureStalls());
                }
            } finally {
                Unsafe.free(payload, PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testAppendBlockingWithZeroDeadlineThrowsImmediatelyOnBackpressure() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long payload = Unsafe.calloc(PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
            try (CursorSendEngine engine = new CursorSendEngine(
                    null, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, 0L)) {
                Assert.assertEquals(0L, engine.appendBlocking(payload, PAYLOAD_LEN));
                Assert.assertEquals(1L, engine.appendBlocking(payload, PAYLOAD_LEN));

                try {
                    engine.appendBlocking(payload, PAYLOAD_LEN);
                    Assert.fail("expected immediate LineSenderException for 0 ns deadline");
                } catch (LineSenderException e) {
                    TestUtils.assertContains(e.getMessage(), "cursor ring backpressured for 0 ms");
                    Assert.assertEquals(1L, engine.getTotalBackpressureStalls());
                }
            } finally {
                Unsafe.free(payload, PAYLOAD_LEN, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testConstructorRejectsNegativeAppendDeadlineNanos() throws Exception {
        long[] invalidDeadlines = {-1L, Long.MIN_VALUE};
        for (int i = 0; i < invalidDeadlines.length; i++) {
            final long badDeadline = invalidDeadlines[i];
            TestUtils.assertMemoryLeak(() -> {
                try {
                    new CursorSendEngine(null, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, badDeadline).close();
                    Assert.fail("expected IllegalArgumentException in memory mode for " + badDeadline);
                } catch (IllegalArgumentException e) {
                    TestUtils.assertContains(e.getMessage(), "appendDeadlineNanos must not be negative");
                }
            });

            // Disk mode: validation must reject before creating the slot directory or acquiring SlotLock.
            final String slotDir = Paths.get(System.getProperty("java.io.tmpdir"),
                    "qdb-neg-deadline-" + System.nanoTime() + "-" + i).toString();
            try {
                TestUtils.assertMemoryLeak(() -> {
                    try {
                        new CursorSendEngine(slotDir, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, badDeadline).close();
                        Assert.fail("expected IllegalArgumentException in disk mode for " + badDeadline);
                    } catch (IllegalArgumentException e) {
                        TestUtils.assertContains(e.getMessage(), "appendDeadlineNanos must not be negative");
                    }
                    Assert.assertFalse("validation must reject before creating slot directory", Files.exists(slotDir));
                    try (CursorSendEngine valid = new CursorSendEngine(slotDir, SEGMENT_BYTES, TWO_SEGMENTS_BYTES, 1_000_000L)) {
                        Assert.assertEquals(-1L, valid.publishedFsn());
                    }
                });
            } finally {
                TestUtils.removeTmpDirRec(slotDir);
            }
        }
    }

    @Test(timeout = 30_000)
    public void testSenderBuildHonorsFiniteSfAppendDeadlineMillis() throws Exception {
        final String wideValue = TestUtils.repeat("x", PAYLOAD_LEN);
        TestUtils.assertMemoryLeak(() -> {
            AckHoldingHandler handler = new AckHoldingHandler();
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + server.getPort()
                        + ";auto_flush_rows=10000"
                        + ";auto_flush_interval=60000"
                        + ";sf_max_segment_bytes=" + SEGMENT_BYTES
                        + ";sf_max_total_bytes=" + TWO_SEGMENTS_BYTES
                        + ";sf_append_deadline_millis=60"
                        + ";close_flush_timeout_millis=5000;")) {
                    try {
                        sender.table("t").stringColumn("s", wideValue).atNow();
                        sender.flush();
                        sender.table("t").stringColumn("s", wideValue).atNow();
                        sender.flush();
                        Assert.assertTrue("first two frames not received by server",
                                handler.awaitReceived(2, 5, TimeUnit.SECONDS));

                        sender.table("t").stringColumn("s", wideValue).atNow();
                        long startNanos = System.nanoTime();
                        try {
                            sender.flush();
                            Assert.fail("expected LineSenderException after 60 ms sf_append_deadline_millis");
                        } catch (LineSenderException e) {
                            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                            TestUtils.assertContains(e.getMessage(), "cursor SF append failed");
                            Assert.assertNotNull("expected backpressure cause", e.getCause());
                            TestUtils.assertContains(e.getCause().getMessage(), "cursor ring backpressured for 60 ms");
                            Assert.assertTrue("threw too early: " + elapsedMillis + " ms", elapsedMillis >= 40L);
                        }
                    } finally {
                        handler.releaseAcks();
                        // Discard the unsent 3rd row so sender.close() drains only frames 0 and 1
                        // without re-entering appendBlocking() under the 60 ms deadline.
                        sender.reset();
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSenderBuildSaturatesLargeSfAppendDeadlineMillisWithoutImmediateThrow() throws Exception {
        long[] deadlines = {
                Long.MAX_VALUE / 1_000_000L + 1L,
                Long.MAX_VALUE
        };
        final String wideValue = TestUtils.repeat("x", PAYLOAD_LEN);

        for (int i = 0; i < deadlines.length; i++) {
            final long deadlineMillis = deadlines[i];
            TestUtils.assertMemoryLeak(() -> {
                AckHoldingHandler handler = new AckHoldingHandler();
                try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                    server.start();
                    Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                    try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + server.getPort()
                            + ";auto_flush_rows=10000"
                            + ";auto_flush_interval=60000"
                            + ";sf_max_segment_bytes=" + SEGMENT_BYTES
                            + ";sf_max_total_bytes=" + TWO_SEGMENTS_BYTES
                            + ";sf_append_deadline_millis=" + deadlineMillis
                            + ";close_flush_timeout_millis=5000;")) {
                        // First two flushes fill the two-segment budget while ACKs are held.
                        sender.table("t").stringColumn("s", wideValue).atNow();
                        sender.flush();
                        sender.table("t").stringColumn("s", wideValue).atNow();
                        sender.flush();
                        Assert.assertTrue("first two frames not received by server",
                                handler.awaitReceived(2, 5, TimeUnit.SECONDS));

                        AtomicReference<Throwable> failure = new AtomicReference<>();
                        CountDownLatch started = new CountDownLatch(1);
                        CountDownLatch finished = new CountDownLatch(1);
                        Thread producer = new Thread(() -> {
                            try {
                                sender.table("t").stringColumn("s", wideValue).atNow();
                                started.countDown();
                                sender.flush();
                            } catch (Throwable t) {
                                failure.set(t);
                            } finally {
                                finished.countDown();
                            }
                        }, "test-sender-saturated-deadline");
                        producer.start();
                        try {
                            Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
                            // Before the fix, sfAppendDeadlineMillis * 1_000_000L wrapped negative and threw immediately.
                            boolean isFinished = finished.await(150, TimeUnit.MILLISECONDS);
                            Assert.assertFalse("flush() threw prematurely for sf_append_deadline_millis="
                                    + deadlineMillis + ": " + failure.get(), isFinished);
                            Assert.assertNull(failure.get());

                            handler.releaseAcks();
                            Assert.assertTrue("flush() did not complete after server ACKed frames",
                                    finished.await(5, TimeUnit.SECONDS));
                            Assert.assertNull("flush() failed after server ACKed frames", failure.get());
                            Assert.assertTrue("third frame not received by server",
                                    handler.awaitReceived(3, 5, TimeUnit.SECONDS));
                        } finally {
                            handler.releaseAcks();
                            producer.join(5_000);
                        }
                        Assert.assertFalse("producer thread did not exit before sender close", producer.isAlive());
                    }
                }
            });
        }
    }

    @Test
    public void testSenderRejectsNonPositiveSfAppendDeadlineMillis() {
        long[] rejected = {Long.MIN_VALUE, -1L, 0L};
        for (int i = 0; i < rejected.length; i++) {
            final long bad = rejected[i];
            try {
                Sender.builder(Sender.Transport.WEBSOCKET)
                        .address("localhost:9000")
                        .sfAppendDeadlineMillis(bad);
                Assert.fail("expected LineSenderException for sf_append_deadline_millis=" + bad);
            } catch (LineSenderException e) {
                TestUtils.assertContains(e.getMessage(), "sf_append_deadline_millis must be > 0");
            }
        }
    }

    private static final class AckHoldingHandler implements TestWebSocketServer.WebSocketServerHandler {
        private final List<PendingFrame> pending = new ArrayList<>();
        private boolean isReleased;
        private long nextSeq;
        private int received;

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            long seq;
            boolean isSendNow;
            synchronized (this) {
                seq = nextSeq++;
                received++;
                isSendNow = isReleased;
                if (!isSendNow) {
                    pending.add(new PendingFrame(client, seq));
                }
                notifyAll();
            }
            if (isSendNow) {
                sendAckQuietly(client, seq);
            }
        }

        boolean awaitReceived(int count, long timeout, TimeUnit unit) throws InterruptedException {
            long deadline = System.nanoTime() + unit.toNanos(timeout);
            synchronized (this) {
                while (received < count) {
                    long remainingNanos = deadline - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        return false;
                    }
                    wait(Math.max(1L, remainingNanos / 1_000_000L));
                }
                return true;
            }
        }

        void releaseAcks() {
            List<PendingFrame> toAck;
            synchronized (this) {
                isReleased = true;
                toAck = new ArrayList<>(pending);
                pending.clear();
            }
            for (int i = 0, n = toAck.size(); i < n; i++) {
                PendingFrame pf = toAck.get(i);
                sendAckQuietly(pf.client, pf.seq);
            }
        }

        private static void sendAckQuietly(TestWebSocketServer.ClientHandler client, long seq) {
            try {
                client.sendBinary(QwpWireTestUtils.buildAck(seq));
            } catch (IOException ignored) {
            }
        }

        private static final class PendingFrame {
            final TestWebSocketServer.ClientHandler client;
            final long seq;

            PendingFrame(TestWebSocketServer.ClientHandler client, long seq) {
                this.client = client;
                this.seq = seq;
            }
        }
    }
}
