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

package io.questdb.client.test.impl;

import io.questdb.client.Completion;
import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressIoThread;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpServerInfo;
import io.questdb.client.cutlass.qwp.client.QueryEvent;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.impl.QueryClientPool;
import io.questdb.client.impl.QueryWorker;
import io.questdb.client.impl.QuestDBImpl;
import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * A pool shutdown whose bounded join expires while the worker's dispatch thread is still inside
 * {@code execute()} must not close the query client under it. {@code QwpQueryClient.close()} frees what a
 * running {@code execute()} uses -- its bind buffer and the connection a reconnect walk is building -- and a
 * walk parked in a native connect or WebSocket upgrade ignores the shutdown interrupt. Closing anyway let the
 * walk reach a healthy endpoint, then write the binds into the freed buffer (SIGSEGV) or publish an I/O
 * thread and connection on the closed client (leak). The dispatch thread now closes the client itself once
 * the call returns.
 */
public class QueryWorkerBusyShutdownTest {
    private static final String SENDER_CFG = "http::addr=127.0.0.1:1;protocol_version=2;auto_flush=off;";

    @Test(timeout = 20_000)
    public void testIdleShutdownWakesARacingEventConsumer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = startServer(new AtomicBoolean());
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=localhost:" + server.getPort() + ";")) {
                client.connect();
                AtomicInteger completed = new AtomicInteger();
                client.execute("SELECT 1", new Handler() {
                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail(message);
                    }

                    @Override
                    public void onExecDone(short opType, long rowsAffected) {
                        completed.incrementAndGet();
                    }
                });
                Assert.assertEquals("consume the query's original terminal event", 1, completed.get());

                Field ioField = QwpQueryClient.class.getDeclaredField("ioThread");
                ioField.setAccessible(true);
                QwpEgressIoThread io = (QwpEgressIoThread) ioField.get(client);
                Field threadField = QwpQueryClient.class.getDeclaredField("ioThreadHandle");
                threadField.setAccessible(true);
                Thread ioThread = (Thread) threadField.get(client);
                FutureTask<QueryEvent> nextEvent = new FutureTask<>(io::takeEvent);
                Thread consumer = new Thread(nextEvent, "idle-shutdown-event-consumer");
                consumer.setDaemon(true);
                consumer.start();
                try {
                    // The completed query leaves currentQueryDone true. Shutdown must still publish a new
                    // event, before closePool() runs, for a consumer racing the now-idle I/O thread's exit.
                    io.shutdown();
                    ioThread.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("the idle I/O thread must stop", ioThread.isAlive());
                    QueryEvent event = nextEvent.get(5, TimeUnit.SECONDS);
                    try {
                        Assert.assertEquals(QueryEvent.KIND_ERROR, event.kind);
                        Assert.assertTrue(event.errorMessage, event.errorMessage.contains("shut down"));
                    } finally {
                        io.releaseEvent(event);
                    }
                } finally {
                    consumer.interrupt();
                    consumer.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("the event consumer must stop", consumer.isAlive());
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testShutdownDuringAReconnectWalkWithBinds() throws Exception {
        assertShutdownDuringAReconnectWalkIsSafe(true);
    }

    @Test(timeout = 60_000)
    public void testShutdownDuringAReconnectWalkWithoutBinds() throws Exception {
        assertShutdownDuringAReconnectWalkIsSafe(false);
    }

    @Test(timeout = 60_000)
    public void testShutdownLeavesTheCloseToADispatchThreadStillInsideExecute() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = startServer(new AtomicBoolean())) {
                AtomicInteger closes = new AtomicInteger();
                AtomicReference<Thread> dispatchThread = new AtomicReference<>();
                CountDownLatch inHandler = new CountDownLatch(1);
                CountDownLatch releaseHandler = new CountDownLatch(1);
                QuestDBImpl db = new QuestDBImpl(
                        SENDER_CFG, "ws::addr=localhost:" + server.getPort() + ";",
                        0, 1, 1, 1,
                        10_000L, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE,
                        slot -> {
                            throw new AssertionError("no sender expected");
                        },
                        client -> {
                            client.setBeforeCloseHookForTest(closes::incrementAndGet);
                            client.connect();
                        });
                try {
                    Query q = db.borrowQuery();
                    // The handler runs on the dispatch thread inside execute() and ignores the shutdown
                    // interrupt, like a reconnect walk parked in a native wait.
                    q.sql("SELECT 1").handler(new Handler() {
                        @Override
                        public void onExecDone(short opType, long rowsAffected) {
                            dispatchThread.set(Thread.currentThread());
                            inHandler.countDown();
                            awaitUninterruptibly(releaseHandler);
                        }
                    }).submit();
                    Assert.assertTrue("the query never reached its handler", inHandler.await(10, TimeUnit.SECONDS));

                    db.close(); // the join gives up after SHUTDOWN_JOIN_MILLIS with the thread still in execute()
                    Assert.assertTrue(dispatchThread.get().isAlive());
                    Assert.assertEquals("the pool must not close the client while its dispatch thread is inside "
                            + "execute()", 0, closes.get());

                    releaseHandler.countDown();
                    dispatchThread.get().join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse("the dispatch thread must exit once execute() returns",
                            dispatchThread.get().isAlive());
                    Assert.assertEquals("the dispatch thread must close its client on the way out", 1, closes.get());
                } finally {
                    releaseHandler.countDown();
                    db.close();
                }
            }
        });
    }

    @Test(timeout = 60_000)
    public void testShutdownPreservesBatchUntilInterruptSwallowingHandlerReturns() throws Exception {
        assertShutdownAfterConsumedInterrupt(true, false);
    }

    @Test(timeout = 60_000)
    public void testShutdownStopsWorkerAfterBatchHandlerConsumesInterrupt() throws Exception {
        assertShutdownAfterConsumedInterrupt(false, false);
    }

    @Test(timeout = 60_000)
    public void testShutdownStopsWorkerAfterConsumedInterruptAndConnectionLoss() throws Exception {
        assertShutdownAfterConsumedInterrupt(false, true);
    }

    @Test(timeout = 60_000)
    public void testStallingEndpointBindsIpv4LoopbackUnderPreferIpv6Addresses() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            verifyStallingEndpointInCurrentJvm();

            // Also run inside a child JVM with -Djava.net.preferIPv6Addresses=true so this test
            // catches any regression back to InetAddress.getLoopbackAddress() under default mvn test flags.
            TestPorts.runForkedIpv6PreferredProbe(StallingEndpointIpv4BindProbe.class, 30L);
        });
    }

    private static boolean awaitThreadTimedWaitingUninterrupted(Thread target, AtomicBoolean stop, long timeoutMillis) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!stop.get()) {
            if (target.getState() == Thread.State.TIMED_WAITING && !target.isInterrupted()) {
                return true;
            }
            if (deadlineNanos - System.nanoTime() <= 0L) {
                return false;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
        }
        return false;
    }

    private static void verifyStallingEndpointInCurrentJvm() throws Exception {
        TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6();
        InetAddress ipv4Loopback = TestPorts.ipv4Loopback();
        CountDownLatch acceptExitEntered = new CountDownLatch(1);
        CountDownLatch releaseAcceptExit = new CountDownLatch(1);
        AtomicBoolean stopCoordinator = new AtomicBoolean(false);
        AtomicBoolean acceptExitCompleted = new AtomicBoolean(false);
        StallingEndpoint stalling = new StallingEndpoint(() -> {
            acceptExitEntered.countDown();
            awaitUninterruptibly(releaseAcceptExit);
            acceptExitCompleted.set(true);
        });
        Socket client = new Socket();
        final Thread closingThread = Thread.currentThread();
        Thread coordinator = new Thread(() -> {
            try {
                if (acceptExitEntered.await(5, TimeUnit.SECONDS)
                        && awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000L)) {
                    // Deliver a mid-join interrupt while close() is joining acceptor, then release acceptor.
                    closingThread.interrupt();
                    if (awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000L)) {
                        releaseAcceptExit.countDown();
                    }
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }, "stalling-close-coordinator");
        coordinator.setDaemon(true);
        boolean closedInterrupted = false;
        boolean acceptCompletedAtReturn;
        boolean acceptorAliveAtReturn;
        try {
            Assert.assertEquals("StallingEndpoint must bind explicit IPv4 loopback 127.0.0.1",
                    ipv4Loopback, stalling.bindAddress());
            client.setSoTimeout(5_000);
            client.connect(new InetSocketAddress(ipv4Loopback, stalling.port()), 5_000);
            Assert.assertTrue("StallingEndpoint must accept connections dialed on 127.0.0.1",
                    stalling.awaitAccept(5, TimeUnit.SECONDS));

            // Close on a pre-interrupted thread with a deterministic exit gate on acceptor so this
            // test fails if close() skips or short-circuits joinUninterruptibly(acceptor, ...).
            coordinator.start();
            Thread.currentThread().interrupt();
            try {
                stalling.close();
                closedInterrupted = Thread.currentThread().isInterrupted();
                acceptCompletedAtReturn = acceptExitCompleted.get();
                acceptorAliveAtReturn = stalling.isAcceptorAlive();
            } finally {
                stopCoordinator.set(true);
                releaseAcceptExit.countDown();
                TestWebSocketServer.joinUninterruptibly(coordinator, 5_000L);
                Thread.interrupted();
            }
            Assert.assertTrue("StallingEndpoint.close() must preserve caller interrupt flag", closedInterrupted);
            Assert.assertTrue("StallingEndpoint.close() returned before acceptor finished exiting",
                    acceptCompletedAtReturn);
            Assert.assertFalse("StallingEndpoint acceptor thread must stop before close() returns",
                    acceptorAliveAtReturn);
            try {
                int r = client.getInputStream().read();
                Assert.assertEquals("StallingEndpoint.close() must close accepted sockets", -1, r);
            } catch (SocketTimeoutException e) {
                Assert.fail("StallingEndpoint.close() left accepted socket open (timed out waiting for EOF)");
            } catch (IOException expected) {
                // TCP RST also confirms the server closed the accepted socket promptly.
            }
        } finally {
            stopCoordinator.set(true);
            releaseAcceptExit.countDown();
            try {
                client.close();
            } catch (IOException ignored) {
            }
            stalling.close();
            TestWebSocketServer.joinUninterruptibly(coordinator, 5_000L);
        }
    }

    public static final class StallingEndpointIpv4BindProbe {
        public static void main(String[] args) throws Exception {
            Assert.assertTrue("child probe must run with -Djava.net.preferIPv6Addresses=true",
                    Boolean.parseBoolean(System.getProperty("java.net.preferIPv6Addresses")));
            verifyStallingEndpointInCurrentJvm();
        }
    }

    private static void assertShutdownAfterConsumedInterrupt(boolean isHandlerHeld, boolean isConnectionDropped)
            throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicInteger queries = new AtomicInteger();
            TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    if (data.length > 0 && data[0] == QwpEgressMsgKind.QUERY_REQUEST) {
                        queries.incrementAndGet();
                        try {
                            client.sendBinary(buildBatch(data));
                        } catch (IOException ignored) {
                            // Surfaces as a transport error. No RESULT_END or response to CANCEL follows.
                        }
                    }
                }
            });
            server.setSendServerInfo(true);
            server.start();
            Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
            CountDownLatch inHandler = new CountDownLatch(1);
            CountDownLatch releaseHandler = new CountDownLatch(1);
            AtomicBoolean hasConsumedInterrupt = new AtomicBoolean();
            AtomicBoolean hasReadBatchAfterShutdown = new AtomicBoolean();
            AtomicInteger closes = new AtomicInteger();
            AtomicInteger failovers = new AtomicInteger();
            AtomicReference<String> error = new AtomicReference<>();
            try (TestWebSocketServer ignored = server;
                 QuestDB db = QuestDB.connect("ws::addr=localhost:" + server.getPort()
                         + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;failover_backoff_initial_ms=0;")) {
                QueryWorker worker = pooledWorker(db);
                Thread dispatch = dispatchThread(db);
                worker.client().setBeforeCloseHookForTest(closes::incrementAndGet);
                try {
                    Query q = db.borrowQuery();
                    Completion completion = q.sql("SELECT v FROM t").handler(new Handler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            Assert.assertEquals(42L, batch.getLongValue(0, 0));
                            inHandler.countDown();
                            try {
                                if (releaseHandler.await(30, TimeUnit.SECONDS)) {
                                    return;
                                }
                                throw new AssertionError("shutdown never interrupted the handler");
                            } catch (InterruptedException consumed) {
                                hasConsumedInterrupt.set(true); // Deliberately do not restore the flag.
                            }
                            if (isConnectionDropped) {
                                server.dropAllConnections();
                            }
                            if (isHandlerHeld) {
                                awaitUninterruptibly(releaseHandler);
                            }
                            // Shutdown must not free or compact the native bytes while the handler reads them.
                            Assert.assertEquals(42L, batch.getLongValue(0, 0));
                            hasReadBatchAfterShutdown.set(true);
                        }

                        @Override
                        public void onError(byte status, String message) {
                            error.set(message);
                        }

                        @Override
                        public void onFailoverReset(long requestId, QwpServerInfo serverInfo) {
                            failovers.incrementAndGet();
                        }
                    }).submit();
                    Assert.assertTrue("the query never reached its handler", inHandler.await(10, TimeUnit.SECONDS));
                    db.close();
                    if (isHandlerHeld) {
                        Assert.assertTrue("the handler must still own its batch", dispatch.isAlive());
                        Assert.assertEquals("shutdown must not free a batch still in use", 0, closes.get());
                        Assert.assertFalse(completion.isDone());
                    }
                    releaseHandler.countDown();
                    dispatch.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse("shutdown must wake a worker even after its handler consumes the interrupt",
                            dispatch.isAlive());
                    Assert.assertTrue(hasConsumedInterrupt.get());
                    Assert.assertTrue(hasReadBatchAfterShutdown.get());
                    Assert.assertEquals("the dispatch thread must close its client exactly once", 1, closes.get());
                    Assert.assertTrue("shutdown must release completion waiters", completion.isDone());
                    try {
                        completion.await();
                        Assert.fail("the cancelled query must fail");
                    } catch (QueryException expected) {
                        Assert.assertNotNull(error.get());
                    }
                    Assert.assertEquals("shutdown must not replay the query", 1, queries.get());
                    Assert.assertEquals(0, failovers.get());
                    Assert.assertEquals(1, server.upgradeRequestCount());
                } finally {
                    releaseHandler.countDown();
                    db.close();
                    server.close();
                    dispatch.join(TimeUnit.SECONDS.toMillis(10));
                }
            }
        });
    }

    /**
     * The failure from the review: a pooled client whose failover reconnect failed reconnects on its next
     * execute(). The walk stalls on an endpoint that accepts TCP but never answers the upgrade, outlasting the
     * 5 s shutdown join, then reaches a healthy endpoint after QuestDB.close() returned.
     */
    private static void assertShutdownDuringAReconnectWalkIsSafe(boolean binds) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicBoolean dropNextQuery = new AtomicBoolean();
            AtomicBoolean tokenOutage = new AtomicBoolean();
            try (TestWebSocketServer healthy = startServer(dropNextQuery);
                 StallingEndpoint stalling = new StallingEndpoint()) {
                // auth_timeout_ms bounds the stalled upgrade: above the 5 s shutdown join, so the walk outlives
                // it, and short enough to keep the test quick
                String cfg = "ws::addr=localhost:" + healthy.getPort() + ",localhost:" + stalling.port()
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;failover_backoff_initial_ms=0"
                        + ";auth_timeout_ms=6500;";
                QuestDB db = QuestDB.connect(cfg, () -> {
                    if (tokenOutage.get()) {
                        throw new IllegalStateException("token outage");
                    }
                    return "TOKEN";
                });
                Thread dispatchThread = dispatchThread(db);
                QwpQueryClient client = pooledWorker(db).client();
                try {
                    // a failover whose reconnect fails leaves the pooled client disconnected
                    dropNextQuery.set(true);
                    tokenOutage.set(true);
                    try (Query q = db.borrowQuery()) {
                        q.sql("SELECT 1").handler(new Handler()).submit().await();
                        Assert.fail("the failover reconnect must fail");
                    } catch (QueryException expected) {
                        // the slot reconnects on its next execute()
                    }
                    tokenOutage.set(false);
                    Assert.assertFalse(client.isConnected());

                    // the next execute() walks the endpoints and parks on the stalling one
                    AtomicInteger executions = new AtomicInteger();
                    Query q = db.borrowQuery();
                    q.sql(binds ? "SELECT $1" : "SELECT 1").handler(new Handler() {
                        @Override
                        public void onExecDone(short opType, long rowsAffected) {
                            executions.incrementAndGet();
                        }
                    });
                    if (binds) {
                        q.binds(b -> b.setLong(0, 42L));
                    }
                    Completion completion = q.submit();
                    Assert.assertTrue("the reconnect walk never reached the stalling endpoint",
                            stalling.awaitAccept(10, TimeUnit.SECONDS));
                    Assert.assertFalse(completion.isDone());

                    db.close(); // returns after the 5 s join, with the walk still parked
                    dispatchThread.join(TimeUnit.SECONDS.toMillis(30)); // the walk resumes, then the thread exits
                    Assert.assertFalse("the dispatch thread must exit", dispatchThread.isAlive());
                    Assert.assertFalse("a closed client must not stay connected", client.isConnected());
                    Assert.assertTrue("shutdown must release the query completion", completion.isDone());
                    Assert.assertEquals("a walk that finishes after shutdown must not execute the query", 0, executions.get());
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (healthy.liveConnectionCount() > 0 && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    Assert.assertEquals("the connection the walk opened must be closed", 0, healthy.liveConnectionCount());
                } finally {
                    db.close();
                    dispatchThread.join(TimeUnit.SECONDS.toMillis(30));
                }
            }
        });
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    if (!latch.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("test never released the handler");
                    }
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static byte[] buildBatch(byte[] queryRequest) {
        int bodyLen = 25; // kind, request id, schema and one non-null LONG value
        ByteBuffer frame = ByteBuffer.allocate(QwpConstants.HEADER_SIZE + bodyLen).order(ByteOrder.LITTLE_ENDIAN);
        frame.putInt(QwpConstants.MAGIC_MESSAGE).put(QwpConstants.VERSION);
        frame.put((byte) 0).put((byte) 0).put((byte) 1).putInt(bodyLen);
        frame.put(QwpEgressMsgKind.RESULT_BATCH).put(queryRequest, 1, 8);
        frame.put((byte) 0).put((byte) 0).put((byte) 1).put((byte) 1); // seq, table name, rows, columns
        frame.put((byte) 1).put((byte) 'v').put(QwpConstants.TYPE_LONG).put((byte) 0);
        frame.putLong(42L);
        return frame.array();
    }

    private static byte[] buildExecDone(byte[] queryRequest) {
        int bodyLen = 1 + 8 + 1 + 1; // msg_kind + request_id + op_type + rows_affected varint
        byte[] frame = new byte[QwpConstants.HEADER_SIZE + bodyLen];
        ByteBuffer bb = ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN);
        bb.put((byte) 'Q').put((byte) 'W').put((byte) 'P').put((byte) '1');
        bb.put((byte) 1);       // version
        bb.put((byte) 0);       // flags
        bb.putShort((short) 0); // table_count
        bb.putInt(bodyLen);     // payload_length
        bb.put(QwpEgressMsgKind.EXEC_DONE);
        bb.put(queryRequest, 1, 8); // echo request_id verbatim
        bb.put((byte) 0);       // op_type
        bb.put((byte) 0);       // rows_affected = 0
        return frame;
    }

    private static Thread dispatchThread(QuestDB db) throws Exception {
        Field f = QueryWorker.class.getDeclaredField("thread");
        f.setAccessible(true);
        return (Thread) f.get(pooledWorker(db));
    }

    @SuppressWarnings("unchecked")
    private static QueryWorker pooledWorker(QuestDB db) throws Exception {
        QueryClientPool pool = ((QuestDBImpl) db).getQueryPoolForTesting();
        Field f = QueryClientPool.class.getDeclaredField("all");
        f.setAccessible(true);
        List<QueryWorker> all = (List<QueryWorker>) f.get(pool);
        Assert.assertEquals(1, all.size());
        return all.get(0);
    }

    private static TestWebSocketServer startServer(AtomicBoolean dropNextQuery) throws IOException, InterruptedException {
        TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            @Override
            public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                if (data.length == 0 || data[0] != QwpEgressMsgKind.QUERY_REQUEST) {
                    return;
                }
                if (dropNextQuery.compareAndSet(true, false)) {
                    // a transport failure mid-query; close from another thread, ClientHandler.close() joins
                    // this read thread
                    Thread dropper = new Thread(client::close, "drop-connection");
                    dropper.setDaemon(true);
                    dropper.start();
                    return;
                }
                try {
                    client.sendBinary(buildExecDone(data));
                } catch (IOException e) {
                    // surfaces to the client as a transport error
                }
            }
        });
        server.setSendServerInfo(true);
        server.start();
        Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
        return server;
    }

    private static class Handler implements QwpColumnBatchHandler {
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

    /**
     * Completes TCP connects and never answers the WebSocket upgrade, like an overloaded or wedged node.
     */
    private static final class StallingEndpoint implements AutoCloseable {
        private final CountDownLatch accepted = new CountDownLatch(1);
        private final Thread acceptor;
        private final List<Socket> held = new ArrayList<>();
        private final Object lock = new Object();
        private final ServerSocket serverSocket;
        private boolean closed;

        StallingEndpoint() throws IOException {
            this(null);
        }

        StallingEndpoint(Runnable acceptExitHook) throws IOException {
            // Pin explicitly to IPv4 loopback (127.0.0.1) to match the AF_INET native Net transport
            // even under -Djava.net.preferIPv6Addresses=true.
            serverSocket = TestPorts.openEphemeralLoopbackServerSocket();
            acceptor = new Thread(() -> {
                try {
                    while (true) {
                        Socket s = serverSocket.accept();
                        boolean closeImmediately;
                        synchronized (lock) {
                            closeImmediately = closed;
                            if (!closeImmediately) {
                                held.add(s);
                            }
                        }
                        if (closeImmediately) {
                            try {
                                s.close();
                            } catch (IOException ignored) {
                            }
                            break;
                        }
                        accepted.countDown();
                    }
                } catch (IOException ignored) {
                    // closed
                } finally {
                    if (acceptExitHook != null) {
                        acceptExitHook.run();
                    }
                }
            }, "stalling-endpoint");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        @Override
        public void close() throws IOException {
            List<Socket> toClose;
            synchronized (lock) {
                closed = true;
                toClose = new ArrayList<>(held);
                held.clear();
            }
            IOException first = null;
            try {
                serverSocket.close();
            } catch (IOException e) {
                first = e;
            }
            for (Socket s : toClose) {
                try {
                    s.close();
                } catch (IOException e) {
                    if (first == null) {
                        first = e;
                    } else {
                        first.addSuppressed(e);
                    }
                }
            }
            TestWebSocketServer.joinUninterruptibly(acceptor, 5_000L);
            if (first != null) {
                throw first;
            }
        }

        boolean awaitAccept(long timeout, TimeUnit unit) throws InterruptedException {
            return accepted.await(timeout, unit);
        }

        InetAddress bindAddress() {
            return serverSocket.getInetAddress();
        }

        boolean isAcceptorAlive() {
            return acceptor.isAlive();
        }

        int port() {
            return serverSocket.getLocalPort();
        }
    }
}
