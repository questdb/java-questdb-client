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
import io.questdb.client.impl.QuestDBImpl;
import io.questdb.client.test.cutlass.qwp.client.QwpEgressFrames;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
    public void testAbandonRestoresTheDefaultTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> s.send(c, QwpEgressFrames.resultEnd(id, 0, 0).toFrame());
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server) + "query_timeout_ms=100;")) {
                try (Query q = db.borrowQuery()) {
                    q.sql("SELECT a()").handler(new NoopHandler()).timeout(7, TimeUnit.MILLISECONDS);
                    q.abandon();
                    q.sql("SELECT b()").handler(new NoopHandler()).submit().await();
                    Assert.assertEquals("abandon() must drop the handle's timeout", 100L, (long) script.timeouts.take());
                }
            } finally {
                script.close();
            }
        });
    }

    @Test(timeout = 30_000)
    public void testAwaitWaitsForTheServerPastTheTimeout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long timeoutMs = 100;
            final long replyDelayMs = 1_500;
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.sendLater(c, replyDelayMs, QwpEgressFrames.queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT,
                            "timeout, query aborted").toFrame());
                } else {
                    s.send(c, QwpEgressFrames.execDone(id, 0, 0).toFrame());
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
    public void testCancelOfASubmissionWaitingForTheWorkerIsNotLost() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> {
                if (n == 1) {
                    s.send(c, QwpEgressFrames.resultEnd(id, 0, 0).toFrame());
                }
                // n == 2: held; only a CANCEL ends it
            };
            script.onCancel = (s, c, id) -> s.send(c,
                    QwpEgressFrames.queryError(id, QwpConstants.STATUS_CANCELLED, "cancelled by client").toFrame());
            try (TestWebSocketServer server = startServer(script, QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
                 QuestDB db = QuestDB.connect(config(server));
                 Query q = db.borrowQuery()) {
                // Park the worker thread once, after the first query, so the second
                // submission waits for it and is cancelled before execute() starts.
                CountDownLatch release = new CountDownLatch(1);
                AtomicBoolean isParkPending = new AtomicBoolean(true);
                ((QuestDBImpl) db).getQueryPoolForTesting().setBusyWorkerHookForTesting(() -> {
                    if (isParkPending.compareAndSet(true, false)) {
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
                q.sql("SELECT s FROM t").handler(new NoopHandler());
                Completion waiting;
                try {
                    q.submit().await();
                    waiting = q.submit();
                    waiting.cancel();
                } finally {
                    release.countDown();
                }
                try {
                    Assert.assertTrue("the cancelled query must end", waiting.await(10, TimeUnit.SECONDS));
                    Assert.fail("the cancelled query must not complete");
                } catch (QueryException e) {
                    Assert.assertEquals("the cancel must reach the query: " + e.getMessage(),
                            QwpConstants.STATUS_CANCELLED, e.getStatus());
                }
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
            script.onQuery = (s, c, id, n) -> s.send(c, QwpEgressFrames.resultEnd(id, 0, 0).toFrame());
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
                    s.send(c, QwpEgressFrames.resultBatchOfLongs(id, 0, 1));
                    // The rest of the result arrives after the handler has thrown.
                    s.sendLater(c, 300, QwpEgressFrames.resultBatchOfLongs(id, 1, 2));
                    s.sendLater(c, 300, QwpEgressFrames.resultEnd(id, 1, 2).toFrame());
                } else {
                    s.send(c, QwpEgressFrames.execDone(id, 0, 0).toFrame());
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
                    s.sendLater(c, 150, QwpEgressFrames.queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT,
                            "timeout, query aborted").toFrame());
                } else {
                    s.send(c, QwpEgressFrames.execDone(id, 0, 0).toFrame());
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
                    s.sendLater(c, 150, QwpEgressFrames.queryError(id, QwpConstants.STATUS_QUERY_TIMEOUT,
                            "timeout, query aborted [runtime=150ms, timeout=100ms]").toFrame());
                } else {
                    s.send(c, QwpEgressFrames.execDone(id, 0, 0).toFrame());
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
                    s.send(c, QwpEgressFrames.execDone(id, 0, 0).toFrame());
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
     * The terminal callback releases the caller while the worker thread is
     * still returning from the job, so close() regularly lands in that
     * window. close() must return the worker there without waiting for the
     * thread: with no budget, or with the caller's interrupt flag set, a wait
     * would give up at once and discard a healthy worker, and each discard
     * would show as one more connection. Hitting the window is a matter of
     * timing, hence the 2,000 cycles.
     */
    private static void assertCloseKeepsTheConnectionOfCompletedQueries(
            String extraConfig,
            boolean interruptBeforeClose
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Script script = new Script();
            script.onQuery = (s, c, id, n) -> s.send(c, QwpEgressFrames.resultEnd(id, 0, 0).toFrame());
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

    private static TestWebSocketServer startServer(Script script, int capabilities) throws Exception {
        TestWebSocketServer server = new TestWebSocketServer(script);
        server.setSendServerInfo(true);
        server.setCapabilities(capabilities);
        server.start();
        Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
        return server;
    }

    @FunctionalInterface
    private interface OnCancel {
        void run(Script script, TestWebSocketServer.ClientHandler client, long requestId);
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
     * {@code QUERY_REQUEST} and answers queries and cancels as each test scripts.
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
        volatile OnCancel onCancel;
        volatile OnQuery onQuery;

        @Override
        public void close() {
            scheduler.shutdownNow();
        }

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            if (data.length == 0) {
                return;
            }
            if (data[0] == QwpEgressMsgKind.CANCEL) {
                OnCancel cancelScript = onCancel;
                if (cancelScript != null) {
                    cancelScript.run(this, client, ByteBuffer.wrap(data, 1, 8).order(ByteOrder.LITTLE_ENDIAN).getLong());
                }
                return;
            }
            if (data[0] != QwpEgressMsgKind.QUERY_REQUEST) {
                return;
            }
            QwpEgressFrames.QueryRequest request = QwpEgressFrames.parseQueryRequest(data);
            timeouts.add(request.timeoutMs);
            OnQuery script = onQuery;
            if (script != null) {
                script.run(this, client, request.requestId, queryCount.incrementAndGet());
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
