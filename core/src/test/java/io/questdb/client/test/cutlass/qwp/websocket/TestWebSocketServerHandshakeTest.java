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
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pins how {@link TestWebSocketServer} treats a client that is slow to send its upgrade request.
 * <p>
 * Each connection's read thread polls its socket with a 100 ms {@code SO_TIMEOUT}. That timeout is the
 * read loop's tick, not a deadline for the client: a client whose request arrives later than one tick after
 * the TCP accept -- a cold JVM loading the upgrade path, a GC pause, a busy CI runner -- must still be
 * upgraded (or rejected with the configured HTTP status). A client that never completes its request must
 * not pin the read thread forever: the server gives up after its handshake timeout and closes the socket.
 */
public class TestWebSocketServerHandshakeTest {

    // Several of the server's 100 ms read ticks.
    private static final long SLOW_CLIENT_PAUSE_MILLIS = 500;
    private static final String UPGRADE_REQUEST = "GET /write/v4 HTTP/1.1\r\n"
            + "Host: localhost\r\n"
            + "Upgrade: websocket\r\n"
            + "Connection: Upgrade\r\n"
            + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            + "Sec-WebSocket-Version: 13\r\n"
            + "\r\n";

    @Test
    public void testIncompleteUpgradeRequestTimesOutAndClosesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            })) {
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
                    assertEquals(0, server.upgradeRequestCount());
                    assertEquals(0, server.handshakeCount());
                }
            }
        });
    }

    @Test
    public void testServerCloseInterruptsPendingHandshake() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            })) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server)) {
                    // Keep the connection open with no bytes sent so the server thread sits in performHandshake().
                    Thread.sleep(200);
                    long closeStartNanos = System.nanoTime();
                    server.close();
                    long closeElapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    assertTrue("server.close() waited on the handshake timeout: " + closeElapsedMillis + "ms",
                            closeElapsedMillis < 4_000);
                    assertEquals(-1, socket.getInputStream().read());
                }
            }
        });
    }

    @Test
    public void testSlowUpgradeRequestStillReceivesConfiguredRoleReject() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            })) {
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

    @Test
    public void testUpgradeRequestArrivingAfterReadTicksIsAccepted() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            })) {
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

    private static Socket connect(TestWebSocketServer server) throws IOException {
        Socket socket = new Socket();
        socket.setSoTimeout(10_000);
        socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getPort()), 5_000);
        return socket;
    }

    private static String readResponseHead(InputStream in) throws IOException {
        StringBuilder response = new StringBuilder();
        while (response.indexOf("\r\n\r\n") < 0) {
            int b = in.read();
            if (b < 0) {
                fail("server closed the connection during the upgrade [response=" + response + ']');
            }
            response.append((char) b);
        }
        return response.toString();
    }
}
