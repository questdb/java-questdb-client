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

package io.questdb.client.test.cutlass.qwp.client;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.qwp.client.QwpSendBacklog;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

public class QwpSchemaSendBacklogTest {
    private static final long SCHEMA_MAX_AGE_NANOS =
            TimeUnit.MILLISECONDS.toNanos(QwpWebSocketSender.DEFAULT_SCHEMA_TTL_MILLIS);

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test(timeout = 45_000)
    public void testAutoSlowLinkBurstDoesNotStallInTableSingleAndMultiTable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertSlowLinkBurstDoesNotStall(1);
            assertSlowLinkBurstDoesNotStall(3);
        });
    }

    @Test(timeout = 15_000)
    public void testAutoUnseenTableDuringLiveSlowServerBacklogDoesNotBlock() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch firstDataReceived = new CountDownLatch(1);
            CountDownLatch releaseData = new CountDownLatch(1);
            SlowableSchemaHandler handler = new SlowableSchemaHandler(101, 1, ColumnType.INT);
            handler.onDataFrame = holdData(firstDataReceived, releaseData);
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "auto")) {
                try {
                    AtomicLong schemaClock = new AtomicLong();
                    AtomicLong backlogClock = new AtomicLong();
                    QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                    ws.setNanoClockForTesting(schemaClock::get);
                    ws.setBacklogNanoClockForTesting(backlogClock::get);

                    sender.table("events").longColumn("value", 1).atNow();
                    sender.flush();
                    Assert.assertTrue("server did not receive first data frame",
                            firstDataReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(1, handler.describeRequests.get());

                    backlogClock.set(QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);
                    schemaClock.set(SCHEMA_MAX_AGE_NANOS + 1);
                    long startNanos = System.nanoTime();
                    sender.table("events").longColumn("value", 2).atNow();
                    sender.table("unseen").stringColumn("legacy_col", "ok").atNow();
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("table() stalled behind slow server: " + elapsedMillis + " ms",
                            elapsedMillis < 2_000);
                    Assert.assertEquals(1, handler.describeRequests.get());
                    sender.flush();

                    releaseData.countDown();
                    Assert.assertTrue(sender.drain(5_000));

                    schemaClock.set(2 * SCHEMA_MAX_AGE_NANOS + 2);
                    sender.table("events").longColumn("value", 3).atNow();
                    Assert.assertEquals(2, handler.describeRequests.get());
                    sender.table("unseen").longColumn("value", 4).atNow();
                    Assert.assertEquals(3, handler.describeRequests.get());
                    sender.flush();
                    Assert.assertTrue(sender.drain(5_000));
                } finally {
                    releaseData.countDown();
                }
            }
        });
    }

    @Test(timeout = 15_000)
    public void testStrictCachedTableDuringLiveSlowServerBacklogDoesNotBlock() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch firstDataReceived = new CountDownLatch(1);
            CountDownLatch releaseData = new CountDownLatch(1);
            SlowableSchemaHandler handler = new SlowableSchemaHandler(102, 1, ColumnType.INT);
            handler.onDataFrame = holdData(firstDataReceived, releaseData);
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "strict")) {
                try {
                    AtomicLong schemaClock = new AtomicLong();
                    AtomicLong backlogClock = new AtomicLong();
                    QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                    ws.setNanoClockForTesting(schemaClock::get);
                    ws.setBacklogNanoClockForTesting(backlogClock::get);

                    sender.table("events").longColumn("value", 1).atNow();
                    sender.flush();
                    Assert.assertTrue(firstDataReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(1, handler.describeRequests.get());

                    backlogClock.set(QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);
                    schemaClock.set(SCHEMA_MAX_AGE_NANOS + 1);
                    long startNanos = System.nanoTime();
                    sender.table("events").longColumn("value", 2).atNow();
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("STRICT cached table() stalled behind slow server: " + elapsedMillis + " ms",
                            elapsedMillis < 2_000);
                    Assert.assertEquals(1, handler.describeRequests.get());
                    sender.flush();

                    releaseData.countDown();
                    Assert.assertTrue(sender.drain(5_000));

                    schemaClock.set(2 * SCHEMA_MAX_AGE_NANOS + 2);
                    sender.table("events").longColumn("value", 3).atNow();
                    Assert.assertEquals(2, handler.describeRequests.get());
                    sender.flush();
                    Assert.assertTrue(sender.drain(5_000));
                } finally {
                    releaseData.countDown();
                }
            }
        });
    }

    @Test(timeout = 15_000)
    public void testRejectionDuringLiveBacklogDoesNotBlockAndRechecksAfterDrain() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch firstDataReceived = new CountDownLatch(1);
            CountDownLatch releaseData = new CountDownLatch(1);
            SlowableSchemaHandler handler = new SlowableSchemaHandler(103, 1, ColumnType.INT);
            handler.onDataFrame = holdData(firstDataReceived, releaseData);
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "auto")) {
                try {
                    AtomicLong backlogClock = new AtomicLong();
                    ((QwpWebSocketSender) sender).setBacklogNanoClockForTesting(backlogClock::get);

                    sender.table("events").longColumn("value", 7).atNow();
                    sender.flush();
                    Assert.assertTrue(firstDataReceived.await(5, TimeUnit.SECONDS));

                    handler.targetType = ColumnType.DOUBLE;
                    handler.version = 2;

                    backlogClock.set(QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);

                    long startNanos = System.nanoTime();
                    try {
                        sender.table("events").doubleColumn("value", 2.5);
                        Assert.fail("expected INVALID_VALUE while backlog suppresses blocking recheck");
                    } catch (LineSenderSchemaException e) {
                        Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                    }
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("rejection recheck stalled behind slow server: " + elapsedMillis + " ms",
                            elapsedMillis < 2_000);
                    Assert.assertEquals(1, handler.describeRequests.get());

                    releaseData.countDown();
                    Assert.assertTrue(sender.drain(5_000));

                    sender.table("events").doubleColumn("value", 2.5).atNow();
                    Assert.assertEquals(2, handler.describeRequests.get());
                    sender.flush();
                    Assert.assertTrue(sender.drain(5_000));
                } finally {
                    releaseData.countDown();
                }
            }
        });
    }

    @Test(timeout = 15_000)
    public void testSlowDescribeConfirmationDoesNotLeaveSchemaImmediatelyStale() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong schemaClock = new AtomicLong(0L);
            SlowableSchemaHandler handler = new SlowableSchemaHandler(104, 1, ColumnType.INT);
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "auto")) {
                ((QwpWebSocketSender) sender).setNanoClockForTesting(schemaClock::get);

                // Cold DESCRIBE takes 2 s on the synthetic clock (> SCHEMA_MAX_AGE_NANOS).
                // Do not drain between batches so only DESCRIBE confirms the schema.
                handler.onDescribe = () -> schemaClock.addAndGet(2 * SCHEMA_MAX_AGE_NANOS);
                sender.table("events");
                Assert.assertEquals(1, handler.describeRequests.get());

                // Next table() right after the slow DESCRIBE must stay fresh for SCHEMA_MAX_AGE_NANOS
                // from completion rather than expiring immediately.
                handler.onDescribe = () -> {
                };
                sender.table("events");
                Assert.assertEquals("schema confirmed at lookup completion must not be immediately stale",
                        1, handler.describeRequests.get());
                schemaClock.addAndGet(SCHEMA_MAX_AGE_NANOS);
                sender.table("events");
                Assert.assertEquals(1, handler.describeRequests.get());

                // One nanosecond past the completion-based age limit triggers revalidation.
                handler.onDescribe = () -> schemaClock.addAndGet(2 * SCHEMA_MAX_AGE_NANOS);
                schemaClock.addAndGet(1);
                sender.table("events");
                Assert.assertEquals(2, handler.describeRequests.get());

                // Fresh again for SCHEMA_MAX_AGE_NANOS after the slow revalidation completed.
                handler.onDescribe = () -> {
                };
                sender.table("events");
                Assert.assertEquals(2, handler.describeRequests.get());
                schemaClock.addAndGet(SCHEMA_MAX_AGE_NANOS);
                sender.table("events");
                Assert.assertEquals(2, handler.describeRequests.get());

                // Slow rejection recheck (> 1 s) with unchanged schema must also anchor the
                // rate-limit interval from completion so the next bad row does not re-describe at once.
                sender.longColumn("value", 1).atNow();
                handler.onDescribe = () -> schemaClock.addAndGet(2 * SCHEMA_MAX_AGE_NANOS);
                try {
                    sender.table("events").doubleColumn("value", 1.5);
                    Assert.fail("expected INVALID_VALUE");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                }
                Assert.assertEquals(3, handler.describeRequests.get());

                handler.onDescribe = () -> {
                };
                try {
                    sender.table("events").doubleColumn("value", 1.5);
                    Assert.fail("expected INVALID_VALUE");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                }
                Assert.assertEquals("slow rejection recheck must rate-limit from completion",
                        3, handler.describeRequests.get());

                // Slow deferred recheck in recheckRejectingSchema() must also confirm from completion.
                schemaClock.addAndGet(SCHEMA_MAX_AGE_NANOS + 1);
                handler.onDescribe = () -> schemaClock.addAndGet(2 * SCHEMA_MAX_AGE_NANOS);
                sender.table("events");
                Assert.assertEquals(4, handler.describeRequests.get());

                handler.onDescribe = () -> {
                };
                try {
                    sender.table("events").doubleColumn("value", 1.5);
                    Assert.fail("expected INVALID_VALUE");
                } catch (LineSenderSchemaException e) {
                    Assert.assertEquals(LineSenderSchemaException.Reason.INVALID_VALUE, e.getReason());
                }
                Assert.assertEquals("slow deferred recheck must rate-limit from completion",
                        4, handler.describeRequests.get());
            }
        });
    }

    @Test(timeout = 15_000)
    public void testAutoSendBacklogLogsWarnOnceAndRecoversAfterDrain() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            ch.qos.logback.classic.Logger logger =
                    (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(QwpWebSocketSender.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            Level savedLevel = logger.getLevel();
            logger.addAppender(appender);
            logger.setLevel(Level.WARN);
            CountDownLatch firstDataReceived = new CountDownLatch(1);
            CountDownLatch releaseData = new CountDownLatch(1);
            SlowableSchemaHandler handler = new SlowableSchemaHandler(105, 1, ColumnType.INT);
            handler.onDataFrame = holdData(firstDataReceived, releaseData);
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "auto")) {
                try {
                    AtomicLong backlogClock = new AtomicLong(0L);
                    ((QwpWebSocketSender) sender).setBacklogNanoClockForTesting(backlogClock::get);

                    sender.table("events").longColumn("value", 1).atNow();
                    sender.flush();
                    Assert.assertTrue(firstDataReceived.await(5, TimeUnit.SECONDS));

                    backlogClock.set(QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);
                    sender.table("unseen").stringColumn("legacy_col", "a").atNow();
                    sender.flush();
                    sender.table("unseen").stringColumn("legacy_col", "b").atNow();
                    sender.flush();

                    Assert.assertEquals(1, countFallbackWarns(appender, "unseen", "send_backlog"));
                    Assert.assertEquals(1, handler.describeRequests.get());

                    releaseData.countDown();
                    Assert.assertTrue(sender.drain(5_000));

                    sender.table("unseen").longColumn("value", 42).atNow();
                    Assert.assertEquals(2, handler.describeRequests.get());
                    sender.flush();
                    Assert.assertTrue(sender.drain(5_000));
                } finally {
                    releaseData.countDown();
                }
            } finally {
                logger.detachAppender(appender);
                logger.setLevel(savedLevel);
            }
        });
    }

    @Test(timeout = 15_000)
    public void testLegacyToSchemaFailoverClearsPriorLegacyFramesFromBacklog() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            int port = TestPorts.findUnusedPort();
            SlowableSchemaHandler legacyHandler = new SlowableSchemaHandler(106, 1, ColumnType.INT);
            TestWebSocketServer legacyServer = new TestWebSocketServer(legacyHandler, false, null, port);
            legacyServer.setAdvertiseSchema(false);
            legacyServer.start();
            Assert.assertTrue(legacyServer.awaitStart(5, TimeUnit.SECONDS));

            CountDownLatch disconnected = new CountDownLatch(1);
            TestWebSocketServer schemaServer = null;
            AtomicLong backlogClock = new AtomicLong(0L);
            try (Sender sender = Sender.builder("ws::addr=localhost:" + port
                            + ";schema_mode=auto;schema_wait_millis=5000;"
                            + "auto_flush_rows=2147483647;auto_flush_bytes=0;auto_flush_interval=2147483646;"
                            + "reconnect_initial_backoff_millis=10;reconnect_max_backoff_millis=50;"
                            + "close_flush_timeout_millis=0;")
                    .connectionListener(event -> {
                        if (event.getKind() == SenderConnectionEvent.Kind.DISCONNECTED) {
                            disconnected.countDown();
                        }
                    })
                    .build()) {
                ((QwpWebSocketSender) sender).setBacklogNanoClockForTesting(backlogClock::get);

                // Write and ack a frame on the legacy peer (highestOkFsn = 0, highestSchemaOkFsn = -1).
                sender.table("events").longColumn("value", 1).atNow();
                Assert.assertTrue(sender.drain(5_000));
                Assert.assertEquals(0, legacyHandler.describeRequests.get());

                // Fail over to a schema-enabled peer.
                legacyServer.close();
                Assert.assertTrue(disconnected.await(5, TimeUnit.SECONDS));

                SlowableSchemaHandler schemaHandler = new SlowableSchemaHandler(106, 1, ColumnType.INT);
                schemaServer = new TestWebSocketServer(schemaHandler, false, null, port);
                schemaServer.setAdvertiseSchema(true);
                schemaServer.start();
                Assert.assertTrue(schemaServer.awaitStart(5, TimeUnit.SECONDS));
                Assert.assertTrue(schemaHandler.awaitPong());

                // Advance backlog clock far past threshold: the legacy-acked frame must NOT
                // look unacked and suppress schema discovery on the schema-enabled peer.
                backlogClock.set(10 * QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);
                sender.table("events").longColumn("value", 2).atNow();
                Assert.assertEquals(1, schemaHandler.describeRequests.get());
                Assert.assertTrue(sender.drain(5_000));
            } finally {
                legacyServer.close();
                if (schemaServer != null) {
                    schemaServer.close();
                }
            }
        });
    }

    private static int countFallbackWarns(ListAppender<ILoggingEvent> appender, String table, String reason) {
        int count = 0;
        for (int i = 0, n = appender.list.size(); i < n; i++) {
            ILoggingEvent event = appender.list.get(i);
            if (event.getLevel() == Level.WARN) {
                String msg = event.getFormattedMessage();
                if (msg.contains("fell back to legacy encoding")
                        && msg.contains("table=" + table)
                        && msg.contains("reason=" + reason)) {
                    count++;
                }
            }
        }
        return count;
    }

    private void assertSlowLinkBurstDoesNotStall(int tableCount) throws Exception {
        SlowableSchemaHandler handler = new SlowableSchemaHandler(200 + tableCount, 1, ColumnType.LONG);
        String[] tables = new String[tableCount];
        for (int i = 0; i < tableCount; i++) {
            tables[i] = "burst_t_" + i;
        }
        String payload = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        try (TestWebSocketServer server = schemaServer(handler);
             ThrottledTcpProxy proxy = new ThrottledTcpProxy(server.getPort(), 256 * 1024)) {
            String sfDir = temporaryFolder.newFolder("slow-link-" + tableCount).getAbsolutePath();
            try (Sender sender = Sender.fromConfig("ws::addr=localhost:" + proxy.getPort()
                    + ";sf_dir=" + sfDir
                    + ";sender_id=slow-" + tableCount
                    + ";sf_max_total_bytes=64m"
                    + ";schema_mode=auto"
                    + ";auto_flush_rows=500"
                    + ";auto_flush_interval=100"
                    + ";close_flush_timeout_millis=0;")) {
                // Warm up each table's schema on an idle wire.
                for (int i = 0; i < tableCount; i++) {
                    sender.table(tables[i]).longColumn("value", 0).stringColumn("pad", payload).atNow();
                }
                Assert.assertTrue(sender.drain(10_000));
                int describesAfterWarmup = handler.describeRequests.get();
                Assert.assertEquals(tableCount, describesAfterWarmup);

                // Push bursts faster than the 256 KiB/s link for 2.2 s (> 2 * DEFAULT_SCHEMA_TTL_MILLIS).
                long burstStartNanos = System.nanoTime();
                long burstEndNanos = burstStartNanos + TimeUnit.MILLISECONDS.toNanos(2_200);
                long batchPaceNanos = TimeUnit.MILLISECONDS.toNanos(25);
                long maxTableMillis = 0L;
                int batches = 0;
                while (System.nanoTime() < burstEndNanos) {
                    for (int row = 0; row < 500; row++) {
                        String table = tables[row % tableCount];
                        long t0 = System.nanoTime();
                        sender.table(table);
                        long dtMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                        if (dtMillis > maxTableMillis) {
                            maxTableMillis = dtMillis;
                        }
                        sender.longColumn("value", batches * 500L + row)
                                .stringColumn("pad", payload)
                                .atNow();
                    }
                    batches++;
                    // Pace producer to ~1.5-2 MiB/s (6-8x the 256 KiB/s link) so the test
                    // builds a multi-second backlog without taking forever to drain. Anchor
                    // to burstStartNanos so oversleeping a park catches up on the next batch.
                    long paceUntil = burstStartNanos + batches * batchPaceNanos;
                    long rem = paceUntil - System.nanoTime();
                    if (rem > 0L) {
                        LockSupport.parkNanos(rem);
                    }
                }

                Assert.assertTrue(
                        "tables=" + tableCount + ": table() stalled behind SF backlog (max="
                                + maxTableMillis + " ms, batches=" + batches + ")",
                        maxTableMillis < 1_000
                );
                Assert.assertEquals(
                        "tables=" + tableCount + ": unexpected blocking DESCRIBE during slow-link burst",
                        describesAfterWarmup,
                        handler.describeRequests.get()
                );
                Assert.assertTrue("tables=" + tableCount + ": expected at least 30 batches in 2.2 s, got " + batches,
                        batches >= 30);

                proxy.disableThrottle();
                Assert.assertTrue(sender.drain(15_000));
                Assert.assertTrue("expected all flushed frames to land", handler.dataFrames.size() >= batches);

                // Backlog cleared after drain: an unseen table describes immediately.
                sender.table("post_drain_" + tableCount).longColumn("value", 1).stringColumn("pad", payload).atNow();
                Assert.assertEquals(describesAfterWarmup + 1, handler.describeRequests.get());
                Assert.assertTrue(sender.drain(5_000));
            }
        }
    }

    @Test(timeout = 15_000)
    public void testAckFeedbackUpdatesSchemaDuringLiveBacklogWithoutDescribe() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch firstDataReceived = new CountDownLatch(1);
            CountDownLatch releaseFirstAck = new CountDownLatch(1);
            CountDownLatch releaseSecondAck = new CountDownLatch(1);
            AtomicInteger dataFrameOrdinal = new AtomicInteger();
            SlowableSchemaHandler handler = new SlowableSchemaHandler(107, 1, ColumnType.INT);
            handler.isSchemaFeedbackEnabled = true;
            handler.onDataFrame = () -> {
                int ordinal = dataFrameOrdinal.getAndIncrement();
                try {
                    if (ordinal == 0) {
                        firstDataReceived.countDown();
                        releaseFirstAck.await(10, TimeUnit.SECONDS);
                    } else if (ordinal == 1) {
                        releaseSecondAck.await(10, TimeUnit.SECONDS);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            };
            try (TestWebSocketServer server = schemaServer(handler);
                 Sender sender = manualFlushSender(server.getPort(), "auto")) {
                try {
                    AtomicLong schemaClock = new AtomicLong();
                    AtomicLong backlogClock = new AtomicLong();
                    QwpWebSocketSender ws = (QwpWebSocketSender) sender;
                    ws.setNanoClockForTesting(schemaClock::get);
                    ws.setBacklogNanoClockForTesting(backlogClock::get);

                    sender.table("events").longColumn("value", 1).atNow();
                    long fsn0 = sender.flushAndGetSequence();
                    Assert.assertTrue(firstDataReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(1, handler.describeRequests.get());

                    handler.targetType = ColumnType.DOUBLE;
                    handler.version = 2;

                    // Backlogged and past max age: keep the cached INT schema without blocking.
                    backlogClock.set(QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS);
                    schemaClock.set(SCHEMA_MAX_AGE_NANOS + 1);
                    sender.table("events").longColumn("value", 2).atNow();
                    sender.flush();
                    Assert.assertEquals(1, handler.describeRequests.get());

                    // Release frame 0 ACK (carrying schema feedback v2 DOUBLE) while frame 1 stays unacked.
                    releaseFirstAck.countDown();
                    Assert.assertTrue(sender.awaitAckedFsn(fsn0, 5_000));

                    // Adopt DOUBLE from ACK feedback while still backlogged, with no extra DESCRIBE.
                    sender.table("events").doubleColumn("value", 2.5).atNow();
                    Assert.assertEquals(1, handler.describeRequests.get());
                    releaseSecondAck.countDown();
                    Assert.assertTrue(sender.drain(5_000));
                } finally {
                    releaseFirstAck.countDown();
                    releaseSecondAck.countDown();
                }
            }
        });
    }

    private static Runnable holdData(CountDownLatch received, CountDownLatch release) {
        return () -> {
            received.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
    }

    private static Sender manualFlushSender(int port, String schemaMode) {
        return Sender.fromConfig("ws::addr=localhost:" + port
                + ";schema_mode=" + schemaMode
                + ";schema_wait_millis=60000;"
                + "auto_flush_rows=2147483647;auto_flush_bytes=0;auto_flush_interval=2147483646;"
                + "close_flush_timeout_millis=0;");
    }

    private static TestWebSocketServer schemaServer(TestWebSocketServer.WebSocketServerHandler handler) throws Exception {
        TestWebSocketServer server = new TestWebSocketServer(handler);
        server.setAdvertiseSchema(true);
        server.start();
        Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
        return server;
    }

    private static byte[] buildAck(long sequence) {
        return ByteBuffer.allocate(11).order(ByteOrder.LITTLE_ENDIAN)
                .put(WebSocketResponse.STATUS_OK)
                .putLong(sequence)
                .putShort((short) 0)
                .array();
    }

    private static byte[] schemaControlFrame(byte[] payload) {
        ByteBuffer frame = ByteBuffer.allocate(QwpConstants.HEADER_SIZE + payload.length).order(ByteOrder.LITTLE_ENDIAN);
        frame.putInt(QwpConstants.MAGIC_MESSAGE)
                .put((byte) QwpConstants.VERSION)
                .put(QwpSchemaProtocol.FLAG_CONTROL)
                .putShort((short) 0)
                .putInt(payload.length)
                .put(payload);
        return frame.array();
    }

    private static final class SlowableSchemaHandler implements TestWebSocketServer.WebSocketServerHandler {
        private final List<byte[]> dataFrames = new ArrayList<>();
        private final AtomicInteger describeRequests = new AtomicInteger();
        private final CountDownLatch pong = new CountDownLatch(1);
        private final int tableId;
        private long ackSequence;
        private long deliveredVersion = -1L;
        private volatile boolean isSchemaFeedbackEnabled;
        private volatile Runnable onDataFrame = () -> {
        };
        private volatile Runnable onDescribe = () -> {
        };
        private volatile int targetType;
        private volatile long version;

        private SlowableSchemaHandler(int tableId, long version, int targetType) {
            this.tableId = tableId;
            this.version = version;
            this.targetType = targetType;
        }

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            if (data.length >= QwpConstants.HEADER_SIZE
                    && data[QwpConstants.HEADER_OFFSET_FLAGS] == QwpSchemaProtocol.FLAG_CONTROL) {
                describeRequests.incrementAndGet();
                onDescribe.run();
                ByteBuffer request = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
                long requestId = request.getLong(QwpConstants.HEADER_SIZE + 1);
                synchronized (this) {
                    deliveredVersion = version;
                }
                send(client, schemaControlFrame(schemaPayload(requestId)));
                return;
            }
            synchronized (this) {
                dataFrames.add(data);
            }
            onDataFrame.run();
            byte[] ackFrame;
            synchronized (this) {
                long seq = ackSequence++;
                if (isSchemaFeedbackEnabled && version != deliveredVersion) {
                    deliveredVersion = version;
                    ackFrame = ackWithSchemaUpdate(seq, "events", schemaPayload(0));
                } else {
                    ackFrame = buildAck(seq);
                }
            }
            send(client, ackFrame);
        }

        private static byte[] ackWithSchemaUpdate(long sequence, String tableName, byte[] schemaPayload) {
            byte[] name = tableName.getBytes(StandardCharsets.UTF_8);
            ByteBuffer out = ByteBuffer.allocate(11 + 2 + 2 + name.length + 4 + schemaPayload.length)
                    .order(ByteOrder.LITTLE_ENDIAN);
            out.put((byte) (WebSocketResponse.STATUS_OK | WebSocketResponse.SCHEMA_FEEDBACK_MODE_UPDATES))
                    .putLong(sequence)
                    .putShort((short) 0)
                    .putShort((short) 1)
                    .putShort((short) name.length)
                    .put(name)
                    .putInt(schemaPayload.length)
                    .put(schemaPayload);
            return out.array();
        }

        @Override
        public void onOpen(TestWebSocketServer.ClientHandler client) {
            try {
                client.sendPing(new byte[]{0x51, 0x57, 0x50});
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public void onPong(TestWebSocketServer.ClientHandler client, byte[] data) {
            if (data.length == 3 && data[0] == 0x51 && data[1] == 0x57 && data[2] == 0x50) {
                pong.countDown();
            }
        }

        private boolean awaitPong() throws InterruptedException {
            return pong.await(5, TimeUnit.SECONDS);
        }

        private byte[] schemaPayload(long requestId) {
            byte[] value = "value".getBytes(StandardCharsets.UTF_8);
            byte[] pad = "pad".getBytes(StandardCharsets.UTF_8);
            int payloadLength = 1 + 8 + 1 + 4 + 8 + 2 + 2
                    + 2 + value.length + 4 + 2
                    + 2 + pad.length + 4 + 2;
            ByteBuffer out = ByteBuffer.allocate(payloadLength).order(ByteOrder.LITTLE_ENDIAN);
            out.put(QwpSchemaProtocol.KIND_SCHEMA)
                    .putLong(requestId)
                    .put((byte) QwpSchemaProtocol.RESULT_KNOWN)
                    .putInt(tableId)
                    .putLong(version)
                    .putShort((short) -1)
                    .putShort((short) 2)
                    .putShort((short) value.length).put(value).putInt(targetType).putShort((short) 0)
                    .putShort((short) pad.length).put(pad).putInt(ColumnType.STRING).putShort((short) 0);
            return out.array();
        }

        private static void send(TestWebSocketServer.ClientHandler client, byte[] frame) {
            try {
                client.sendBinary(frame);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }
    }

    /**
     * Loopback TCP proxy that caps client-to-server throughput to simulate a
     * slow WAN link while leaving the connection open.
     */
    private static final class ThrottledTcpProxy implements Closeable {
        private final ServerSocket serverSocket;
        private final Thread acceptThread;
        private final List<Socket> openSockets = new ArrayList<>();
        private final List<Thread> workers = new ArrayList<>();
        private volatile boolean closed;
        private volatile int bytesPerSecond;

        private ThrottledTcpProxy(int upstreamPort, int bytesPerSecond) throws IOException {
            this.bytesPerSecond = bytesPerSecond;
            this.serverSocket = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
            this.acceptThread = new Thread(() -> acceptLoop(upstreamPort), "throttled-proxy-accept");
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        }

        private int getPort() {
            return serverSocket.getLocalPort();
        }

        private void disableThrottle() {
            bytesPerSecond = 0;
        }

        private void acceptLoop(int upstreamPort) {
            while (!closed) {
                try {
                    Socket client = serverSocket.accept();
                    Socket upstream = new Socket(InetAddress.getLoopbackAddress(), upstreamPort);
                    client.setTcpNoDelay(true);
                    upstream.setTcpNoDelay(true);
                    synchronized (openSockets) {
                        if (closed) {
                            closeQuietly(client);
                            closeQuietly(upstream);
                            return;
                        }
                        openSockets.add(client);
                        openSockets.add(upstream);
                    }
                    Thread c2s = new Thread(() -> pump(client, upstream, true), "proxy-c2s");
                    Thread s2c = new Thread(() -> pump(upstream, client, false), "proxy-s2c");
                    c2s.setDaemon(true);
                    s2c.setDaemon(true);
                    synchronized (workers) {
                        workers.add(c2s);
                        workers.add(s2c);
                    }
                    c2s.start();
                    s2c.start();
                } catch (IOException e) {
                    if (closed) {
                        return;
                    }
                }
            }
        }

        private void pump(Socket src, Socket dst, boolean throttle) {
            byte[] buf = new byte[4096];
            long windowStartNanos = System.nanoTime();
            long bytesInWindow = 0L;
            try {
                InputStream in = src.getInputStream();
                OutputStream out = dst.getOutputStream();
                int n;
                while (!closed && (n = in.read(buf)) != -1) {
                    out.write(buf, 0, n);
                    out.flush();
                    int rate = throttle ? bytesPerSecond : 0;
                    if (rate > 0) {
                        bytesInWindow += n;
                        long expectedNanos = (bytesInWindow * 1_000_000_000L) / rate;
                        long elapsedNanos = System.nanoTime() - windowStartNanos;
                        if (expectedNanos > elapsedNanos) {
                            LockSupport.parkNanos(expectedNanos - elapsedNanos);
                        }
                        if (elapsedNanos > 1_000_000_000L) {
                            windowStartNanos = System.nanoTime();
                            bytesInWindow = 0L;
                        }
                    }
                }
            } catch (IOException ignored) {
            } finally {
                closeQuietly(src);
                closeQuietly(dst);
            }
        }

        @Override
        public void close() {
            closed = true;
            closeQuietly(serverSocket);
            synchronized (openSockets) {
                for (int i = 0, n = openSockets.size(); i < n; i++) {
                    closeQuietly(openSockets.get(i));
                }
                openSockets.clear();
            }
            try {
                acceptThread.join(2_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            List<Thread> toJoin;
            synchronized (workers) {
                toJoin = new ArrayList<>(workers);
            }
            for (int i = 0, n = toJoin.size(); i < n; i++) {
                try {
                    toJoin.get(i).join(2_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private static void closeQuietly(Closeable c) {
            try {
                c.close();
            } catch (IOException ignored) {
            }
        }
    }
}
