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

import io.questdb.client.test.tools.TestUtils;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
            final AtomicReference<Thread> clientThread = new AtomicReference<Thread>();
            TestWebSocketServer.WebSocketServerHandler slowOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    clientThread.set(Thread.currentThread());
                    openEntered.countDown();
                    parkUninterruptiblyMillis(250);
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(slowOpenHandler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    out.write(UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String response = readResponseHead(socket.getInputStream());
                    assertTrue(response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue("onOpen did not run", openEntered.await(5, TimeUnit.SECONDS));

                    Thread.currentThread().interrupt();
                    boolean wasInterrupted;
                    try {
                        server.dropAllConnections();
                        wasInterrupted = Thread.currentThread().isInterrupted();
                    } finally {
                        Thread.interrupted();
                    }
                    assertTrue("caller interrupt flag must be preserved", wasInterrupted);
                    assertNotNull(clientThread.get());
                    assertFalse("dropAllConnections() returned while client readThread was still alive",
                            clientThread.get().isAlive());
                    assertTrue("server acceptThread should remain alive after dropAllConnections()",
                            server.isAcceptThreadAlive());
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

    @Test(timeout = 30_000)
    public void testServerBindsIpv4LoopbackForPlaintextAndTls() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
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
                    assertTrue("upgrade over explicit 127.0.0.1 failed: " + response,
                            response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertEquals(1, plain.handshakeCount());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseInterruptedMidJoinStillJoinsThreadsAndPreservesInterrupt() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch openEntered = new CountDownLatch(1);
            final CountDownLatch closeStarting = new CountDownLatch(1);
            final AtomicReference<Thread> clientThread = new AtomicReference<Thread>();
            TestWebSocketServer.WebSocketServerHandler slowOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    clientThread.set(Thread.currentThread());
                    openEntered.countDown();
                    parkUninterruptiblyMillis(350);
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(slowOpenHandler)) {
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
                        try {
                            if (closeStarting.await(5, TimeUnit.SECONDS)) {
                                Thread.sleep(50);
                                closingThread.interrupt();
                                Thread.sleep(50);
                                closingThread.interrupt();
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }, "close-interrupter");
                    interrupter.start();

                    boolean wasInterrupted;
                    try {
                        closeStarting.countDown();
                        server.close();
                        wasInterrupted = Thread.currentThread().isInterrupted();
                    } finally {
                        Thread.interrupted();
                        interrupter.join(5_000);
                    }
                    assertTrue("interrupt delivered during close() must be preserved", wasInterrupted);
                    assertFalse("acceptThread must have terminated before server.close() returned",
                            server.isAcceptThreadAlive());
                    assertNotNull(clientThread.get());
                    assertFalse("client readThread must have terminated despite mid-join interrupts",
                            clientThread.get().isAlive());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testServerCloseOnInterruptedThreadJoinsAcceptAndClientThreads() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch bothOpened = new CountDownLatch(2);
            final List<Thread> clientThreads = new CopyOnWriteArrayList<Thread>();
            TestWebSocketServer.WebSocketServerHandler slowOpenHandler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onOpen(TestWebSocketServer.ClientHandler client) {
                    clientThreads.add(Thread.currentThread());
                    bothOpened.countDown();
                    parkUninterruptiblyMillis(250);
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(slowOpenHandler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket s1 = connect(server); Socket s2 = connect(server)) {
                    byte[] req = UPGRADE_REQUEST.getBytes(StandardCharsets.US_ASCII);
                    s1.getOutputStream().write(req);
                    s1.getOutputStream().flush();
                    s2.getOutputStream().write(req);
                    s2.getOutputStream().flush();
                    assertTrue(readResponseHead(s1.getInputStream()).startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue(readResponseHead(s2.getInputStream()).startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    assertTrue("both client handlers did not enter onOpen", bothOpened.await(5, TimeUnit.SECONDS));

                    Thread.currentThread().interrupt();
                    long closeStartNanos = System.nanoTime();
                    boolean wasInterrupted;
                    try {
                        server.close();
                        wasInterrupted = Thread.currentThread().isInterrupted();
                    } finally {
                        Thread.interrupted();
                    }
                    long closeElapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    assertTrue("caller interrupt flag must be preserved", wasInterrupted);
                    assertTrue("server.close() returned without waiting for client handlers: " + closeElapsedMillis + "ms",
                            closeElapsedMillis >= 150);
                    assertTrue("server.close() took too long: " + closeElapsedMillis + "ms",
                            closeElapsedMillis < 4_000);
                    assertFalse("acceptThread must have terminated before server.close() returned",
                            server.isAcceptThreadAlive());
                    assertEquals(2, clientThreads.size());
                    for (Thread t : clientThreads) {
                        assertFalse("client readThread must have terminated before server.close() returned",
                                t.isAlive());
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testTlsStartHandshakeFailureClosesSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = TestWebSocketServer.tls(NOOP_HANDLER)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    OutputStream out = socket.getOutputStream();
                    long startNanos = System.nanoTime();
                    // Send a truncated TLS handshake record header and half-close so SSLSocket.startHandshake()
                    // fails with an IOException (EOFException / SSLHandshakeException).
                    out.write(new byte[]{0x16, 0x03, 0x01, 0x00, 0x20});
                    out.flush();
                    socket.shutdownOutput();

                    InputStream in = socket.getInputStream();
                    byte[] buf = new byte[256];
                    try {
                        while (in.read(buf) >= 0) {
                            // drain any TLS fatal alert bytes until EOF
                        }
                    } catch (IOException ignored) {
                        // TCP RST or socket close after TLS alert also confirms peer closed
                    }
                    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    assertTrue("closing after TLS startHandshake failure took too long: " + elapsedMillis + "ms",
                            elapsedMillis < 3_000);
                    await(() -> server.openClientSocketCount() == 0,
                            "server kept TLS client socket open after startHandshake failure");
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

    private static void parkUninterruptiblyMillis(long durationMillis) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(durationMillis);
        while (true) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                return;
            }
            LockSupport.parkNanos(remainingNanos);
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
