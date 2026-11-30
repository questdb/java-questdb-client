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


package io.questdb.client.test;

import io.questdb.client.Completion;
import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@link Query#timeout} through the {@link QuestDB} facade: the timeout goes to
 * the server as an override of its default, and the client keeps no deadline of
 * its own. A query the server stops is reported as a {@link QueryException}
 * whose {@link QueryException#isTimeout()} holds, however late the server
 * reports it, while the pooled, authenticated connection stays open and serves
 * the following queries. A worker whose connection failed is replaced rather
 * than reused, while one whose query has ended goes back to the pool at once --
 * even when close() has no budget or the caller's interrupt flag is set. A
 * handler that throws -- on the timeout, or mid-result -- fails only its own
 * submission.
 */
public class QueryTimeoutFacadeTest {

    @Test(timeout = 30_000)
    public void testAwaitWaitsForTheServerPastTheTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long timeoutMs = 100;
            final long replyDelayMs = 1_500;
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.sendLater(c, replyDelayMs,
                            queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT, "timeout, query aborted"));
                } else {
                    s.send(c, execDone(id));
                }
            };
            // failover=off and a short close budget: a client that gave up on the
            // slow query would fail every later query on this connection.
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server) + "query_close_timeout_ms=200;failover=off;")) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT slow()").handler(new NoopHandler()).timeout(timeoutMs, TimeUnit.MILLISECONDS);
                    long start = System.nanoTime();
                    QueryException e = assertTimesOut(q);
                    long awaitMs = elapsedMs(start);
                    Assert.assertEquals("timeout, query aborted", e.getMessage());
                    Assert.assertTrue("await() must wait for the server's report, returned after " + awaitMs + "ms",
                            awaitMs >= replyDelayMs);
                }
                try (Query q = db.borrowQuery()) {
                    q.sql("INSERT INTO t VALUES (1)").handler(new NoopHandler());
                    assertOwnOutcome(q);
                }
                Assert.assertEquals("a slow query must not cost the connection", 1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }
    @Test(timeout = 30_000)
    public void testCloseWithoutBudgetKeepsTheConnectionOfCompletedQueries() throws Exception {
        assertCloseKeepsTheConnectionOfCompletedQueries("query_close_timeout_ms=0;", false);
    }

    @Test(timeout = 30_000)
    public void testConfiguredDefaultAppliesAndHandleCanOverrideIt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> s.send(c, resultEnd(id));
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server) + "query_timeout_ms=100;")) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT 1").handler(new NoopHandler());
                    q.submit().await();
                    Assert.assertEquals("the configured default must go on the wire", 100L, (long) script.timeouts.take());

                    q.timeout(250, TimeUnit.MILLISECONDS).submit().await();
                    Assert.assertEquals("the handle's timeout must override the default", 250L, (long) script.timeouts.take());

                    q.timeout(1, TimeUnit.MICROSECONDS).submit().await();
                    Assert.assertEquals("a positive timeout below 1ms must not become none", 1L, (long) script.timeouts.take());

                    q.timeout(0, TimeUnit.MILLISECONDS).submit().await();
                    Assert.assertEquals("timeout 0 must send none, so the server's default applies",
                            -1L, (long) script.timeouts.take());
                }
                // A fresh borrow starts from the configured default again.
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT 1").handler(new NoopHandler()).submit().await();
                    Assert.assertEquals(100L, (long) script.timeouts.take());
                }
                Assert.assertEquals("all queries must share one connection", 1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }
    @Test(timeout = 30_000)
    public void testInterruptedCloseKeepsTheConnectionOfCompletedQueries() throws Exception {
        assertCloseKeepsTheConnectionOfCompletedQueries("", true);
    }

    @Test(timeout = 30_000)
    public void testThrowingBatchHandlerFailsOnlyItsOwnSubmission() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.send(c, firstBatch(id));
                    // The rest of the result arrives after the handler has thrown.
                    s.sendLater(c, 300, nextBatch(id));
                    s.sendLater(c, 300, resultEnd(id));
                } else {
                    s.send(c, execDone(id));
                }
            };
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server));
                 Query q = db.borrowQuery()) {
                final IllegalStateException failure = new IllegalStateException("handler failed");
                q.sql("SELECT s FROM t").handler(new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        throw failure;
                    }

                    @Override
                    public void onEnd(long totalRows) {
                    }

                    @Override
                    public void onError(byte status, String message) {
                    }
                });
                try {
                    q.submit().await();
                    Assert.fail("the submission whose handler threw must fail");
                } catch (QueryException e) {
                    Assert.assertSame("the handler's exception must be its own submission's outcome",
                            failure, e.getCause());
                }

                RecordingHandler next = new RecordingHandler();
                q.sql("INSERT INTO t VALUES (1)").handler(next);
                assertOwnOutcome(q);
                Assert.assertTrue("the next submission must get its own reply", next.execDone);
                Assert.assertEquals("the abandoned query's rows must not reach the next submission",
                        0, next.batches.get());
                Assert.assertEquals("the connection must be reused", 1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }

    @Test(timeout = 30_000)
    public void testThrowingHandlerLeavesTheNextSubmissionIntact() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.sendLater(c, 150, queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT, "timeout, query aborted"));
                } else {
                    s.send(c, execDone(id));
                }
            };
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server))) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT slow()").handler(new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            throw new IllegalStateException("handler failed: " + message);
                        }
                    }).timeout(100, TimeUnit.MILLISECONDS);
                    // onError releases the caller before its exception leaves the
                    // worker's execute(), so the next submission can race that exception.
                    assertTimesOut(q);

                    q.sql("INSERT INTO t VALUES (1)").handler(new NoopHandler()).timeout(0, TimeUnit.MILLISECONDS);
                    assertOwnOutcome(q);
                }
                try (Query q = db.borrowQuery()) {
                    q.sql("INSERT INTO t VALUES (2)").handler(new NoopHandler());
                    assertOwnOutcome(q);
                }
                Assert.assertEquals("the connection must be reused", 1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }
    @Test(timeout = 30_000)
    public void testTimedOutQueryKeepsThePooledConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.sendLater(c, 150, queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT,
                            "timeout, query aborted [runtime=150ms, timeout=100ms]"));
                } else {
                    s.send(c, execDone(id));
                }
            };
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server))) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT slow()").handler(new NoopHandler()).timeout(100, TimeUnit.MILLISECONDS);
                    QueryException e = assertTimesOut(q);
                    Assert.assertTrue("the server's report must reach the caller: " + e.getMessage(),
                            e.getMessage().startsWith("timeout, query aborted"));

                    // The same handle, and so the same connection, runs the next query.
                    q.sql("INSERT INTO t VALUES (1)").submit().await();
                }
                try (Query q = db.borrowQuery()) {
                    q.sql("INSERT INTO t VALUES (2)").handler(new NoopHandler()).submit().await();
                }
                Assert.assertEquals("the authenticated connection must be kept across the timeout",
                        1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }

    @Test(timeout = 30_000)
    public void testWorkerWhoseConnectionFailedIsReplaced() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.closeConnection(c);
                } else {
                    s.send(c, execDone(id));
                }
            };
            // failover=off: the client cannot replace the connection by itself, so
            // the next query succeeds only if the pool discarded the worker.
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server) + "failover=off;")) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT slow()").handler(new NoopHandler()).timeout(100, TimeUnit.MILLISECONDS);
                    try {
                        q.submit().await();
                        Assert.fail("the query must fail with its connection");
                    } catch (QueryException e) {
                        Assert.assertFalse("a failed connection is not a timeout: " + e.getMessage(), e.isTimeout());
                    }
                }
                try (Query q = db.borrowQuery()) {
                    q.sql("INSERT INTO t VALUES (1)").handler(new NoopHandler());
                    assertOwnOutcome(q);
                }
                Assert.assertEquals("the failed connection must be replaced by a new one", 2, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }
    /**
     * The terminal callback releases the caller while the worker thread is still
     * returning from the job, so close() regularly lands in that window. It must
     * return the worker there rather than give up on it: each discard would show
     * as one more connection. Hitting the window is a matter of timing; the
     * zero-budget and interrupted-close cases of QueryCloseDrainTest pin it
     * deterministically.
     */
    private static void assertCloseKeepsTheConnectionOfCompletedQueries(
            String extraConfig,
            boolean interruptBeforeClose
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> s.send(c, resultEnd(id));
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server) + extraConfig)) {
                NoopHandler handler = new NoopHandler();
                for (int i = 0; i < 2_000; i++) {
                    try (Query q = db.borrowQuery()) {
                        q.sql("SELECT 1").handler(handler).submit().await();
                        if (interruptBeforeClose) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    if (interruptBeforeClose) {
                        Assert.assertTrue("close() must preserve the caller's interrupt flag", Thread.interrupted());
                    }
                }
                Assert.assertEquals("closing a handle whose query has ended must keep its connection",
                        1, server.handshakeCount());
            } finally {
                script.close();
            }
        });
    }

    private static void assertOwnOutcome(Query q) throws InterruptedException {
        try {
            q.submit().await();
        } catch (QueryException e) {
            Assert.fail("the submission must get its own outcome, got status=" + e.getStatus()
                    + ", message=" + e.getMessage() + ", cause=" + e.getCause());
        }
    }

    private static QueryException assertTimesOut(Query q) throws InterruptedException {
        try {
            q.submit().await();
        } catch (QueryException e) {
            Assert.assertTrue("expected a query timeout, got status=" + e.getStatus() + ": " + e.getMessage(),
                    e.isTimeout());
            return e;
        }
        Assert.fail("the query must time out");
        return null;
    }

    private static String config(TestWebSocketServer server) {
        return "ws::addr=localhost:" + server.getPort()
                + ";auth_timeout_ms=2000;sender_pool_min=0;query_pool_min=1;query_pool_max=1;";
    }

    private static long elapsedMs(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    private static byte[] execDone(long requestId) {
        return frame(QwpEgressMsgKind.EXEC_DONE, requestId, new byte[]{0, 0}); // op_type, rows_affected
    }

    /**
     * RESULT_BATCH {@code batch_seq == 0}: the schema (one VARCHAR column) and a
     * single row.
     */
    private static byte[] firstBatch(long requestId) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        putVarint(body, 0);       // batch_seq
        putVarint(body, 0);       // table name length
        putVarint(body, 1);       // row_count
        putVarint(body, 1);       // column_count
        putVarint(body, 1);       // column name length
        body.write('s');
        body.write(QwpConstants.TYPE_VARCHAR);
        putVarcharCell(body, "a");
        return frame(QwpEgressMsgKind.RESULT_BATCH, requestId, 1, body.toByteArray());
    }

    private static byte[] frame(byte msgKind, long requestId, byte[] body) {
        return frame(msgKind, requestId, 0, body);
    }

    private static byte[] frame(byte msgKind, long requestId, int tableCount, byte[] body) {
        int payloadLen = 1 + 8 + body.length;
        ByteBuffer bb = ByteBuffer.allocate(QwpConstants.HEADER_SIZE + payloadLen).order(ByteOrder.LITTLE_ENDIAN);
        bb.putInt(QwpConstants.MAGIC_MESSAGE);
        bb.put(QwpConstants.VERSION);
        bb.put((byte) 0);       // flags
        bb.putShort((short) tableCount);
        bb.putInt(payloadLen);
        bb.put(msgKind);
        bb.putLong(requestId);
        bb.put(body);
        return bb.array();
    }

    /**
     * Continuation RESULT_BATCH ({@code batch_seq == 1}): one row against the
     * schema of {@link #firstBatch}.
     */
    private static byte[] nextBatch(long requestId) {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        putVarint(body, 1);       // batch_seq
        putVarint(body, 0);       // table name length
        putVarint(body, 1);       // row_count
        putVarcharCell(body, "b");
        return frame(QwpEgressMsgKind.RESULT_BATCH, requestId, 1, body.toByteArray());
    }

    private static void putVarcharCell(ByteArrayOutputStream body, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        body.write(0);            // null_flag: no nulls
        ByteBuffer offsets = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        offsets.putInt(0).putInt(bytes.length);
        body.write(offsets.array(), 0, 8);
        body.write(bytes, 0, bytes.length);
    }

    private static void putVarint(ByteArrayOutputStream out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.write((int) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        out.write((int) value);
    }

    private static byte[] queryError(long requestId, byte status, String message) {
        byte[] msg = message.getBytes(StandardCharsets.UTF_8);
        ByteBuffer body = ByteBuffer.allocate(1 + 2 + msg.length).order(ByteOrder.LITTLE_ENDIAN);
        body.put(status).putShort((short) msg.length).put(msg);
        return frame(QwpEgressMsgKind.QUERY_ERROR, requestId, body.array());
    }

    private static long readVarint(byte[] buf, int[] pos) {
        long value = 0;
        int shift = 0;
        while (true) {
            byte b = buf[pos[0]++];
            value |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
            shift += 7;
        }
    }

    private static byte[] resultEnd(long requestId) {
        return frame(QwpEgressMsgKind.RESULT_END, requestId, new byte[]{0, 0}); // final_seq, total_rows
    }

    private static TestWebSocketServer startServer(Script script, int capabilities) throws Exception {
        TestWebSocketServer server = new TestWebSocketServer(script);
        server.setSendServerInfo(true);
        server.setCapabilities(capabilities);
        server.start();
        Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
        return server;
    }

    /**
     * The {@code timeout_ms} of a captured {@code QUERY_REQUEST}, or {@code -1}
     * when it carries none. Assumes no binds.
     */
    private static long timeoutOf(byte[] f) {
        int[] p = {1 + 8};
        long sqlLen = readVarint(f, p);
        p[0] += (int) sqlLen;
        readVarint(f, p);         // initial_credit
        readVarint(f, p);         // bind count
        if (p[0] >= f.length) {
            return -1L;
        }
        long flags = readVarint(f, p);
        return (flags & QwpEgressMsgKind.QUERY_FLAG_TIMEOUT) != 0 ? readVarint(f, p) : -1L;
    }

    @FunctionalInterface
    private interface OnQuery {
        void run(Script script, TestWebSocketServer.ClientHandler client, long requestId, int queryNumber);
    }

    private static final class NoopHandler implements QwpColumnBatchHandler {
        @Override
        public void onBatch(QwpColumnBatch batch) {
        }

        @Override
        public void onEnd(long totalRows) {
        }

        @Override
        public void onError(byte status, String message) {
        }
    }

    private static final class RecordingHandler implements QwpColumnBatchHandler {
        final AtomicInteger batches = new AtomicInteger();
        volatile boolean execDone;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            batches.incrementAndGet();
        }

        @Override
        public void onEnd(long totalRows) {
        }

        @Override
        public void onError(byte status, String message) {
        }

        @Override
        public void onExecDone(short opType, long rowsAffected) {
            execDone = true;
        }
    }

    /**
     * Scripted egress server. Records the {@code timeout_ms} of every
     * {@code QUERY_REQUEST} and replies as each test scripts.
     */
    private static final class Script implements TestWebSocketServer.WebSocketServerHandler, AutoCloseable {
        // timeout_ms of each QUERY_REQUEST, in order; -1 when the request carries none.
        final LinkedBlockingQueue<Long> timeouts = new LinkedBlockingQueue<>();
        private final AtomicInteger queryCount = new AtomicInteger();
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "scripted-egress-server");
            t.setDaemon(true);
            return t;
        });
        volatile OnQuery onQuery;

        @Override
        public void close() {
            scheduler.shutdownNow();
        }

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            if (data.length < 9) {
                return;
            }
            long requestId = ByteBuffer.wrap(data, 1, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
            if (data[0] == QwpEgressMsgKind.QUERY_REQUEST) {
                timeouts.add(timeoutOf(data));
                OnQuery script = onQuery;
                if (script != null) {
                    script.run(this, client, requestId, queryCount.incrementAndGet());
                }
            }
        }

        void closeConnection(TestWebSocketServer.ClientHandler client) {
            try {
                client.sendClose(1011, "scripted failure");
            } catch (IOException ignore) {
                // the client went away; the test's assertions report the outcome
            }
        }

        void send(TestWebSocketServer.ClientHandler client, byte[] frame) {
            try {
                client.sendBinary(frame);
            } catch (IOException ignore) {
                // the client went away; the test's assertions report the outcome
            }
        }

        void sendLater(TestWebSocketServer.ClientHandler client, long delayMs, byte[] frame) {
            scheduler.schedule(() -> send(client, frame), delayMs, TimeUnit.MILLISECONDS);
        }
    }
}
