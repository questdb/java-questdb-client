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

package io.questdb.client.test.cutlass.qwp.websocket;

import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pins how {@link TestWebSocketServer} handles slow, incomplete, or interrupted HTTP upgrade handshakes.
 */
public class TestWebSocketServerHandshakeTest {

    private static final TestWebSocketServer.WebSocketServerHandler NOOP_HANDLER =
            new TestWebSocketServer.WebSocketServerHandler() {
            };
    // Several of the server's 100 ms read ticks.
    private static final long SLOW_CLIENT_PAUSE_MILLIS = 500;
    private static final String UPGRADE_REQUEST = "GET /write/v4 HTTP/1.1\r\n"
            + "Host: localhost\r\n"
            + "Upgrade: websocket\r\n"
            + "Connection: Upgrade\r\n"
            + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            + "Sec-WebSocket-Version: 13\r\n"
            + "\r\n";

    @Test(timeout = 30_000)
    public void testIncompleteUpgradeRequestTimesOutAndClosesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.setHandshakeTimeoutMillis(300);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    // Half a request, then silence.
                    out.write(UPGRADE_REQUEST.substring(0, 20).getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    assertEquals("the server must close a connection whose upgrade request never completes",
                            -1, socket.getInputStream().read());
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closed before the handshake timeout: " + elapsedMillis + "ms",
                            elapsedMillis >= 200);
                    assertTrue("closed too late past the 300ms handshake timeout: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseInterruptsPendingHandshake() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    // Wait until the server thread is confirmed inside performHandshake().
                    await(() -> server.pendingHandshakeCount() == 1,
                            "server thread did not enter performHandshake()");
                    // Ride past one 100 ms SO_TIMEOUT tick so we confirm the server stays in
                    // performHandshake() rather than aborting before server.close().
                    Thread.sleep(200);
                    assertEquals("server exited performHandshake() before server.close()",
                            1, server.pendingHandshakeCount());

                    long closeStartNanos = System.nanoTime();
                    server.close();
                    long closeElapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    assertTrue("server.close() waited on the handshake timeout: " + closeElapsedMillis + "ms",
                            closeElapsedMillis < 4_000);
                    assertEquals(0, server.pendingHandshakeCount());
                    assertEquals(-1, socket.getInputStream().read());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSlowDripUpgradeRequestTimesOutAndClosesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.setHandshakeTimeoutMillis(300);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                try (Socket socket = connect(server)) {
                    socket.setTcpNoDelay(true);
                    OutputStream out = socket.getOutputStream();
                    byte[] fullRequest = UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII);
                    int dripBytes = 20;
                    boolean peerClosed = false;
                    // Drip 20 bytes at 1 byte every 40 ms (~800 ms, always < 100 ms SO_TIMEOUT so
                    // SocketTimeoutException never fires), then send the remainder of the valid
                    // request. Without a per-iteration deadline check, the server would accept the
                    // full request with 101 at ~800 ms instead of closing at the 300 ms deadline.
                    for (int i = 0; i < dripBytes; i++) {
                        try {
                            out.write(fullRequest[i]);
                            out.flush();
                        } catch (IOException closed) {
                            peerClosed = true;
                            break;
                        }
                        Thread.sleep(40);
                    }
                    if (!peerClosed) {
                        try {
                            out.write(fullRequest, dripBytes, fullRequest.length - dripBytes);
                            out.flush();
                            assertEquals("slow-drip handshake must be closed on deadline, not upgraded",
                                    -1, socket.getInputStream().read());
                        } catch (IOException resetAfterClose) {
                            // Writing bytes after the server closed the socket can elicit TCP RST.
                        }
                    }
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("slow-drip closed before handshake timeout: " + elapsedMillis + "ms",
                            elapsedMillis >= 200);
                    assertTrue("slow-drip bypassed 300ms handshake timeout: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testSlowUpgradeRequestStillReceivesConfiguredRoleReject() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.setRejectWithRole("REPLICA");
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    // Stall longer than one 100 ms SO_TIMEOUT tick before sending the upgrade request.
                    Thread.sleep(SLOW_CLIENT_PAUSE_MILLIS);
                    out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                    out.flush();

                    String response = readResponseHead(socket.getInputStream());
                    assertTrue("expected 421 role rejection after slow handshake, got: " + response,
                            response.startsWith("HTTP/1.1 421 Misdirected Request\r\n"));
                    assertTrue("expected X-QuestDB-Role: REPLICA, got: " + response,
                            response.contains("X-QuestDB-Role: REPLICA\r\n"));
                    assertEquals(1, server.roleRejectCount());
                    assertEquals("server must close socket after 421 reject",
                            -1, socket.getInputStream().read());
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept client socket open after 421 reject");
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testUpgradeRequestArrivingAfterReadTicksIsAccepted() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    byte[] request = UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII);
                    int half = request.length / 2;
                    // Nothing at all for several ticks after the accept: the first read times out.
                    Thread.sleep(SLOW_CLIENT_PAUSE_MILLIS);
                    out.write(request, 0, half);
                    out.flush();
                    // Stall again mid-request: a read in the middle of the request times out.
                    Thread.sleep(SLOW_CLIENT_PAUSE_MILLIS);
                    out.write(request, half, request.length - half);
                    out.flush();

                    String response = readResponseHead(socket.getInputStream());
                    assertTrue("slow upgrade rejected: " + response,
                            response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    // RFC 6455 section 1.3 sample key and its accept value.
                    assertTrue("wrong accept key: " + response,
                            response.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"));
                    assertEquals(1, server.upgradeRequestCount());
                    assertEquals(1, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testDropAllConnectionsOnInterruptedThreadJoinsClientThread() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch openEntered = new CountDownLatch(1);
            final CountDownLatch releaseOpen = new CountDownLatch(1);
            final CountDownLatch dropStarting = new CountDownLatch(1);
            final AtomicBoolean stopCoordinator = new AtomicBoolean(false);
            final AtomicBoolean openCompleted = new AtomicBoolean(false);
            final AtomicReference<Thread> clientThread = new AtomicReference<Thread>();
            TestWebSocketServer.WebSocketServerHandler latchedOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    clientThread.set(Thread.currentThread());
                    openEntered.countDown();
                    awaitLatchUninterruptibly(releaseOpen, 10_000);
                    openCompleted.set(true);
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(latchedOpenHandler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String response = readResponseHead(socket.getInputStream());
                    assertTrue(response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue("onOpen did not run", openEntered.await(5, TimeUnit.SECONDS));

                    final Thread callerThread = Thread.currentThread();
                    Thread coordinator = new Thread(() -> {
                        if (awaitLatchUninterruptibly(dropStarting, 5_000)
                                && awaitThreadTimedWaitingUninterrupted(callerThread, stopCoordinator, 5_000)) {
                            releaseOpen.countDown();
                        }
                    }, "drop-coordinator");
                    coordinator.start();

                    Thread.currentThread().interrupt();
                    boolean wasInterrupted;
                    boolean completedAtReturn;
                    boolean clientAliveAtReturn;
                    boolean acceptAliveAtReturn;
                    try {
                        dropStarting.countDown();
                        server.dropAllConnections();
                        // Snapshot all post-conditions immediately upon return, BEFORE finally releases latches.
                        wasInterrupted = Thread.currentThread().isInterrupted();
                        completedAtReturn = openCompleted.get();
                        clientAliveAtReturn = clientThread.get() != null && clientThread.get().isAlive();
                        acceptAliveAtReturn = server.isAcceptThreadAlive();
                    } finally {
                        stopCoordinator.set(true);
                        releaseOpen.countDown();
                        TestWebSocketServer.joinUninterruptibly(coordinator, 5_000);
                        Thread.interrupted();
                    }
                    assertTrue("caller interrupt flag must be preserved", wasInterrupted);
                    assertTrue("dropAllConnections() returned before onOpen completed", completedAtReturn);
                    assertNotNull(clientThread.get());
                    assertFalse("dropAllConnections() returned while client readThread was still alive",
                            clientAliveAtReturn);
                    assertTrue("server acceptThread should remain alive after dropAllConnections()",
                            acceptAliveAtReturn);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testHalfClosedIncompleteUpgradeRequestClosesServerSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    out.write("GET /write/v4 HTTP/1.1\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    socket.shutdownOutput();

                    long startNanos = System.nanoTime();
                    assertEquals("server must close its socket after EOF during upgrade request",
                            -1, socket.getInputStream().read());
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closing after half-closed upgrade took too long: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept client socket open after EOF during handshake");
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testJoinUninterruptiblyBoundsTimeoutAndPreservesInterruptFlag() throws Exception {
        // null and self-thread early returns must not alter interrupt status.
        try {
            TestWebSocketServer.joinUninterruptibly(null, 100);
            assertFalse(Thread.currentThread().isInterrupted());
            TestWebSocketServer.joinUninterruptibly(Thread.currentThread(), 100);
            assertFalse(Thread.currentThread().isInterrupted());

            Thread.currentThread().interrupt();
            TestWebSocketServer.joinUninterruptibly(null, 100);
            assertTrue("null join must preserve interrupt flag", Thread.currentThread().isInterrupted());
            TestWebSocketServer.joinUninterruptibly(Thread.currentThread(), 100);
            assertTrue("self join must preserve interrupt flag", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        // Bounded timeout on a live thread: must exit promptly (never join(0)) and preserve interrupt status.
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        Thread sleeper = new Thread(() -> {
            started.countDown();
            awaitLatchUninterruptibly(release, 10_000);
        }, "join-timeout-target");
        sleeper.start();
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));

            // 1. Un-interrupted caller times out cleanly without setting interrupt flag.
            long start1 = System.nanoTime();
            TestWebSocketServer.joinUninterruptibly(sleeper, 100);
            long elapsed1 = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start1);
            assertTrue("un-interrupted join timed out too fast: " + elapsed1 + "ms", elapsed1 >= 50);
            assertTrue("un-interrupted join exceeded timeout bound: " + elapsed1 + "ms", elapsed1 < 2_000);
            assertFalse("un-interrupted join must not set interrupt flag", Thread.currentThread().isInterrupted());
            assertTrue("target thread should still be alive", sleeper.isAlive());

            // 2. Pre-interrupted caller still waits for timeoutMillis and restores interrupt flag on timeout.
            Thread.currentThread().interrupt();
            boolean wasInterrupted;
            long elapsed2;
            try {
                long start2 = System.nanoTime();
                TestWebSocketServer.joinUninterruptibly(sleeper, 100);
                elapsed2 = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start2);
                wasInterrupted = Thread.currentThread().isInterrupted();
            } finally {
                Thread.interrupted();
            }
            assertTrue("interrupted join returned early instead of waiting for timeout: " + elapsed2 + "ms",
                    elapsed2 >= 50);
            assertTrue("interrupted join exceeded timeout bound: " + elapsed2 + "ms", elapsed2 < 2_000);
            assertTrue("interrupted join must preserve interrupt flag on timeout", wasInterrupted);
            assertTrue("target thread should still be alive", sleeper.isAlive());
        } finally {
            release.countDown();
            TestWebSocketServer.joinUninterruptibly(sleeper, 5_000);
            Thread.interrupted();
        }
    }

    @Test(timeout = 30_000)
    public void testOversizedUpgradeRequestClosesSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    byte[] oversized = new byte[8193];
                    Arrays.fill(oversized, (byte) 'A');
                    long startNanos = System.nanoTime();
                    out.write(oversized);
                    out.flush();

                    assertEquals("server must close socket immediately on oversized upgrade request",
                            -1, socket.getInputStream().read());
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closing oversized upgrade took too long: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept client socket open after oversized upgrade request");
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 90_000)
    public void testServerBindsIpv4LoopbackForPlaintextAndTls() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            verifyIpv4LoopbackBindInCurrentJvm();

            // Also verify in a child JVM with -Djava.net.preferIPv6Addresses=true so this test
            // catches any regression back to InetAddress.getLoopbackAddress() under default mvn test flags.
            Path output = Files.createTempFile("qdb-ws-ipv4-bind-probe", ".log");
            Process process = null;
            try {
                String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
                String classpath = buildChildClasspath();
                process = new ProcessBuilder(
                        java,
                        "-Djava.net.preferIPv6Addresses=true",
                        "-cp", classpath,
                        Ipv4LoopbackBindProbe.class.getName()
                )
                        .redirectErrorStream(true)
                        .redirectOutput(output.toFile())
                        .start();
                assertTrue("IPv4 loopback child probe timed out", process.waitFor(60, TimeUnit.SECONDS));
                String childLog = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
                assertEquals("IPv4 loopback child probe failed under -Djava.net.preferIPv6Addresses=true:\n" + childLog,
                        0, process.exitValue());
            } finally {
                if (process != null) {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                }
                Files.deleteIfExists(output);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseInterruptedMidJoinStillJoinsThreadsAndPreservesInterrupt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch openEntered = new CountDownLatch(1);
            final CountDownLatch acceptExited = new CountDownLatch(1);
            final CountDownLatch releaseOpen = new CountDownLatch(1);
            final AtomicBoolean stopInterrupter = new AtomicBoolean(false);
            final AtomicBoolean openCompleted = new AtomicBoolean(false);
            final AtomicReference<Thread> clientThread = new AtomicReference<Thread>();
            TestWebSocketServer.WebSocketServerHandler latchedOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    clientThread.set(Thread.currentThread());
                    openEntered.countDown();
                    awaitLatchUninterruptibly(releaseOpen, 10_000);
                    openCompleted.set(true);
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(latchedOpenHandler)) {
                server.setAcceptLoopExitHook(acceptExited::countDown);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String response = readResponseHead(socket.getInputStream());
                    assertTrue(response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue("onOpen did not run", openEntered.await(5, TimeUnit.SECONDS));

                    final Thread closingThread = Thread.currentThread();
                    Thread interrupter = new Thread(() -> {
                        // Wait until acceptThread has exited and closingThread is actively blocked inside
                        // ClientHandler.close()'s joinUninterruptibly (TIMED_WAITING with cleared flag),
                        // deliver two distinct mid-join interrupts (waiting for closingThread to catch each
                        // InterruptedException and re-enter TIMED_WAITING), and only then release onOpen.
                        if (awaitLatchUninterruptibly(acceptExited, 5_000)
                                && awaitThreadTimedWaitingUninterrupted(closingThread, stopInterrupter, 5_000)) {
                            closingThread.interrupt();
                            if (awaitThreadTimedWaitingUninterrupted(closingThread, stopInterrupter, 5_000)) {
                                closingThread.interrupt();
                                if (awaitThreadTimedWaitingUninterrupted(closingThread, stopInterrupter, 5_000)) {
                                    releaseOpen.countDown();
                                }
                            }
                        }
                    }, "close-interrupter");
                    interrupter.start();

                    boolean wasInterrupted;
                    boolean completedAtReturn;
                    boolean acceptAliveAtReturn;
                    boolean clientAliveAtReturn;
                    try {
                        server.close();
                        // Snapshot all post-conditions immediately upon return, BEFORE finally releases latches.
                        wasInterrupted = Thread.currentThread().isInterrupted();
                        completedAtReturn = openCompleted.get();
                        acceptAliveAtReturn = server.isAcceptThreadAlive();
                        clientAliveAtReturn = clientThread.get() != null && clientThread.get().isAlive();
                    } finally {
                        stopInterrupter.set(true);
                        releaseOpen.countDown();
                        // Join interrupter uninterruptibly BEFORE clearing the interrupt flag so no late
                        // interrupt can fail join() or leak past finally.
                        TestWebSocketServer.joinUninterruptibly(interrupter, 5_000);
                        Thread.interrupted();
                    }
                    assertTrue("interrupt delivered during close() must be preserved", wasInterrupted);
                    assertFalse("interrupt flag must be cleared before test exit", Thread.currentThread().isInterrupted());
                    assertTrue("server.close() returned before onOpen completed", completedAtReturn);
                    assertFalse("acceptThread must have terminated before server.close() returned",
                            acceptAliveAtReturn);
                    assertNotNull(clientThread.get());
                    assertFalse("client readThread must have terminated despite mid-join interrupts",
                            clientAliveAtReturn);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseOnInterruptedThreadJoinsAcceptAndClientThreads() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch firstOpened = new CountDownLatch(1);
            final CountDownLatch secondOpened = new CountDownLatch(1);
            final CountDownLatch acceptExited = new CountDownLatch(1);
            final CountDownLatch releaseFirst = new CountDownLatch(1);
            final CountDownLatch releaseSecond = new CountDownLatch(1);
            final AtomicBoolean stopCoordinator = new AtomicBoolean(false);
            final AtomicInteger openIndex = new AtomicInteger(0);
            final AtomicInteger completedHandlers = new AtomicInteger(0);
            final AtomicReference<Thread> firstClientThread = new AtomicReference<Thread>();
            final AtomicReference<Thread> secondClientThread = new AtomicReference<Thread>();
            TestWebSocketServer.WebSocketServerHandler latchedOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    int idx = openIndex.getAndIncrement();
                    if (idx == 0) {
                        firstClientThread.set(Thread.currentThread());
                        firstOpened.countDown();
                        awaitLatchUninterruptibly(releaseFirst, 10_000);
                    } else {
                        secondClientThread.set(Thread.currentThread());
                        secondOpened.countDown();
                        awaitLatchUninterruptibly(releaseSecond, 10_000);
                    }
                    completedHandlers.incrementAndGet();
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(latchedOpenHandler)) {
                server.setAcceptLoopExitHook(acceptExited::countDown);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket s1 = connect(server)) {
                    byte[] req = UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII);
                    s1.getOutputStream().write(req);
                    s1.getOutputStream().flush();
                    assertTrue(readResponseHead(s1.getInputStream()).startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue("first client handler did not enter onOpen", firstOpened.await(5, TimeUnit.SECONDS));

                    try (Socket s2 = connect(server)) {
                        s2.getOutputStream().write(req);
                        s2.getOutputStream().flush();
                        assertTrue(readResponseHead(s2.getInputStream()).startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                        assertTrue("second client handler did not enter onOpen", secondOpened.await(5, TimeUnit.SECONDS));

                        final Thread closingThread = Thread.currentThread();
                        Thread coordinator = new Thread(() -> {
                            // Wait for acceptThread to exit and closingThread to enter client 1's join,
                            // release client 1, wait for client 1 to terminate and closingThread to enter
                            // client 2's join (after restoring interrupt status), then release client 2.
                            if (awaitLatchUninterruptibly(acceptExited, 5_000)
                                    && awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000)) {
                                releaseFirst.countDown();
                                Thread t1 = firstClientThread.get();
                                if (t1 != null) {
                                    TestWebSocketServer.joinUninterruptibly(t1, 5_000);
                                }
                                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                                if (awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000)) {
                                    releaseSecond.countDown();
                                }
                            }
                        }, "multi-client-close-coordinator");
                        coordinator.start();

                        Thread.currentThread().interrupt();
                        boolean wasInterrupted;
                        int completedAtReturn;
                        boolean acceptAliveAtReturn;
                        boolean firstAliveAtReturn;
                        boolean secondAliveAtReturn;
                        try {
                            server.close();
                            // Snapshot all post-conditions immediately upon return, BEFORE finally releases latches.
                            wasInterrupted = Thread.currentThread().isInterrupted();
                            completedAtReturn = completedHandlers.get();
                            acceptAliveAtReturn = server.isAcceptThreadAlive();
                            firstAliveAtReturn = firstClientThread.get() != null && firstClientThread.get().isAlive();
                            secondAliveAtReturn = secondClientThread.get() != null && secondClientThread.get().isAlive();
                        } finally {
                            stopCoordinator.set(true);
                            releaseFirst.countDown();
                            releaseSecond.countDown();
                            TestWebSocketServer.joinUninterruptibly(coordinator, 5_000);
                            Thread.interrupted();
                        }
                        assertTrue("caller interrupt flag must be preserved", wasInterrupted);
                        assertEquals("server.close() returned before both client handlers completed",
                                2, completedAtReturn);
                        assertFalse("acceptThread must have terminated before server.close() returned",
                                acceptAliveAtReturn);
                        assertNotNull(firstClientThread.get());
                        assertNotNull(secondClientThread.get());
                        assertFalse("first client readThread must have terminated before server.close() returned",
                                firstAliveAtReturn);
                        assertFalse("second client readThread must have terminated before server.close() returned",
                                secondAliveAtReturn);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseOnInterruptedThreadJoinsAcceptThreadIndependently() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch acceptExitEntered = new CountDownLatch(1);
            final CountDownLatch releaseAcceptExit = new CountDownLatch(1);
            final AtomicBoolean stopCoordinator = new AtomicBoolean(false);
            final AtomicBoolean acceptExitCompleted = new AtomicBoolean(false);
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.setAcceptLoopExitHook(() -> {
                    acceptExitEntered.countDown();
                    awaitLatchUninterruptibly(releaseAcceptExit, 10_000);
                    acceptExitCompleted.set(true);
                });
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                final Thread closingThread = Thread.currentThread();
                Thread coordinator = new Thread(() -> {
                    if (awaitLatchUninterruptibly(acceptExitEntered, 5_000)
                            && awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000)) {
                        // Deliver a mid-join interrupt while server.close() is actively joining acceptThread,
                        // wait for joinUninterruptibly to catch InterruptedException and re-enter join(),
                        // then release acceptThread to exit.
                        closingThread.interrupt();
                        if (awaitThreadTimedWaitingUninterrupted(closingThread, stopCoordinator, 5_000)) {
                            releaseAcceptExit.countDown();
                        }
                    }
                }, "accept-join-coordinator");
                coordinator.start();

                Thread.currentThread().interrupt();
                boolean wasInterrupted;
                boolean acceptCompletedAtReturn;
                boolean acceptAliveAtReturn;
                try {
                    server.close();
                    // Snapshot all post-conditions immediately upon return, BEFORE finally releases latches.
                    wasInterrupted = Thread.currentThread().isInterrupted();
                    acceptCompletedAtReturn = acceptExitCompleted.get();
                    acceptAliveAtReturn = server.isAcceptThreadAlive();
                } finally {
                    stopCoordinator.set(true);
                    releaseAcceptExit.countDown();
                    TestWebSocketServer.joinUninterruptibly(coordinator, 5_000);
                    Thread.interrupted();
                }
                assertTrue("caller interrupt flag must be preserved", wasInterrupted);
                assertTrue("server.close() returned before acceptThread finished exiting", acceptCompletedAtReturn);
                assertFalse("acceptThread must have terminated before server.close() returned",
                        acceptAliveAtReturn);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testTlsStartHandshakeTimeoutClosesSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = TestWebSocketServer.tls(NOOP_HANDLER)) {
                server.setHandshakeTimeoutMillis(300);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                try (Socket socket = connect(server)) {
                    // Send nothing so SSLSocket.startHandshake() hits SocketTimeoutException at 300ms.
                    // Without ClientHandler.start()'s finally socket.close(), JDK 11+/25 JSSE leaves the
                    // server SSLSocket open after SocketTimeoutException and the client read below times out.
                    socket.setSoTimeout(5_000);
                    InputStream in = socket.getInputStream();
                    byte[] buf = new byte[256];
                    try {
                        while (in.read(buf) >= 0) {
                            // drain any TLS alert bytes until EOF
                        }
                    } catch (SocketTimeoutException e) {
                        throw e;
                    } catch (IOException ignored) {
                        // TCP RST after TLS close also confirms peer closed promptly
                    }
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closed before TLS handshake timeout: " + elapsedMillis + "ms",
                            elapsedMillis >= 200);
                    assertTrue("closing after TLS startHandshake timeout took too long: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept TLS client socket open after startHandshake timeout");
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testUpgradeRequestMissingWebSocketKeyClosesSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    long startNanos = System.nanoTime();
                    out.write("GET /write/v4 HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();

                    assertEquals("server must close socket immediately when Sec-WebSocket-Key is missing",
                            -1, socket.getInputStream().read());
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closing missing-key upgrade took too long: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept client socket open after missing Sec-WebSocket-Key");
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    private static void await(BooleanSupplier condition, String failureMessage) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadlineNanos >= 0) {
                fail(failureMessage);
            }
            Thread.sleep(5);
        }
    }

    private static Socket connect(TestWebSocketServer server) throws IOException {
        Socket socket = new Socket();
        try {
            socket.setSoTimeout(10_000);
            socket.connect(new InetSocketAddress(server.getBindAddress(), server.getPort()), 5_000);
            return socket;
        } catch (IOException e) {
            try {
                socket.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private static boolean awaitLatchUninterruptibly(CountDownLatch latch, long timeoutMillis) {
        boolean interrupted = Thread.interrupted();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            while (true) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    return latch.getCount() == 0L;
                }
                try {
                    return latch.await(remainingNanos, TimeUnit.NANOSECONDS);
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

    private static boolean awaitThreadTimedWaitingUninterrupted(Thread target, AtomicBoolean stop, long timeoutMillis) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!stop.get()) {
            if (target.getState() == Thread.State.TIMED_WAITING && !target.isInterrupted()) {
                return true;
            }
            if (deadlineNanos - System.nanoTime() <= 0L) {
                return false;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        return false;
    }

    private static String buildChildClasspath() {
        String cp = System.getProperty("java.class.path", "");
        String mp = System.getProperty("jdk.module.path", "");
        if (mp == null || mp.isEmpty()) {
            return cp;
        }
        if (cp == null || cp.isEmpty()) {
            return mp;
        }
        return cp + File.pathSeparator + mp;
    }

    private static SSLContext createTrustAllSslContext() throws Exception {
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, new TrustManager[]{new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) {
            }

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) {
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
        }}, new SecureRandom());
        return ctx;
    }

    private static void verifyIpv4LoopbackBindInCurrentJvm() throws Exception {
        InetAddress ipv4Loopback = InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        try (TestWebSocketServer plain = new TestWebSocketServer(NOOP_HANDLER);
             TestWebSocketServer tls = TestWebSocketServer.tls(NOOP_HANDLER)) {
            assertEquals("plaintext server must bind IPv4 loopback 127.0.0.1",
                    ipv4Loopback, plain.getBindAddress());
            assertEquals("TLS server must bind IPv4 loopback 127.0.0.1",
                    ipv4Loopback, tls.getBindAddress());

            plain.start();
            assertTrue(plain.awaitStart(5, TimeUnit.SECONDS));
            try (Socket socket = new Socket()) {
                socket.setSoTimeout(5_000);
                socket.connect(new InetSocketAddress(ipv4Loopback, plain.getPort()), 5_000);
                OutputStream out = socket.getOutputStream();
                out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                out.flush();
                String response = readResponseHead(socket.getInputStream());
                assertTrue("plaintext upgrade over explicit 127.0.0.1 failed: " + response,
                        response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                assertEquals(1, plain.handshakeCount());
            }

            tls.start();
            assertTrue(tls.awaitStart(5, TimeUnit.SECONDS));
            SSLContext sslContext = createTrustAllSslContext();
            try (SSLSocket tlsSocket = (SSLSocket) sslContext.getSocketFactory().createSocket()) {
                tlsSocket.setSoTimeout(5_000);
                tlsSocket.connect(new InetSocketAddress(ipv4Loopback, tls.getPort()), 5_000);
                tlsSocket.startHandshake();
                OutputStream out = tlsSocket.getOutputStream();
                out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                out.flush();
                String response = readResponseHead(tlsSocket.getInputStream());
                assertTrue("TLS upgrade over explicit 127.0.0.1 failed: " + response,
                        response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                assertEquals(1, tls.handshakeCount());
            }
        }

        // Verify TestPorts binds IPv4 loopback explicitly (even under -Djava.net.preferIPv6Addresses=true).
        assertEquals("TestPorts.ipv4Loopback() must return 127.0.0.1", ipv4Loopback, TestPorts.ipv4Loopback());
        try (ServerSocket s = TestPorts.openEphemeralLoopbackServerSocket()) {
            assertEquals("TestPorts ephemeral probe socket must bind IPv4 loopback 127.0.0.1",
                    ipv4Loopback, s.getInetAddress());
        }
        int port = TestPorts.findUnusedPort();
        assertTrue("findUnusedPort returned invalid port: " + port, port > 0 && port <= 65_535);
        int[] ports = TestPorts.findUnusedPorts(2);
        assertEquals(2, ports.length);
        assertTrue("findUnusedPorts must return distinct ports", ports[0] != ports[1]);
    }

    public static class Ipv4LoopbackBindProbe {
        public static void main(String[] args) throws Exception {
            verifyIpv4LoopbackBindInCurrentJvm();
        }
    }

    private static String readResponseHead(InputStream in) throws IOException {
        StringBuilder response = new StringBuilder();
        while (response.indexOf("\r\n\r\n") < 0) {
            int b = in.read();
            if (b < 0) {
                fail("server closed the connection during the upgrade [response=" + response + ']');
            }
            response.append((char) b);
            if (response.length() > 8192) {
                fail("upgrade response exceeded 8192 bytes");
            }
        }
        return response.toString();
    }
}
