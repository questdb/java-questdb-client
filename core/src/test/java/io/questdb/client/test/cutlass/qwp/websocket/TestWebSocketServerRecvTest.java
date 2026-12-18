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

import io.questdb.client.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pins {@link TestWebSocketServer}'s receive-path invariants:
 * <ul>
 *   <li>Pipelined frames near or past the 64 KiB initial receive buffer grow the buffer rather than overflowing.</li>
 *   <li>Frames split across arbitrary TCP chunk boundaries (including 16-bit and 64-bit length headers) reassemble intact.</li>
 *   <li>Frames past the configured cap, invalid lengths, and uncaught handler exceptions close the socket immediately
 *       instead of leaving a silent open connection that hangs the client until its drain timeout.</li>
 *   <li>A handler-initiated {@code client.close()} stops dispatching trailing frames already buffered in the same read.</li>
 * </ul>
 */
public class TestWebSocketServerRecvTest {

    @Test
    public void testFragmentedTcpWritesAcrossHeaderAndPayload() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            List<byte[]> received = new CopyOnWriteArrayList<>();
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    received.add(data);
                    try {
                        client.sendBinary(new byte[]{(byte) received.size()});
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    int[] sizes = {0, 125, 126, 1_024, 65_535, 65_536, 80_000};
                    List<byte[]> expected = new ArrayList<>(sizes.length);
                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    for (int i = 0; i < sizes.length; i++) {
                        byte[] payload = patternedPayload(sizes[i], i + 1);
                        expected.add(payload);
                        writeMaskedBinaryFrame(wire, payload, maskKey(i + 1));
                    }

                    byte[] bytes = wire.toByteArray();
                    // Drip the first 64 bytes one byte at a time, then prime-sized chunks to stress every boundary.
                    int pos = 0;
                    while (pos < Math.min(64, bytes.length)) {
                        out.write(bytes, pos, 1);
                        out.flush();
                        pos++;
                    }
                    int chunk = 1_301;
                    while (pos < bytes.length) {
                        int n = Math.min(chunk, bytes.length - pos);
                        out.write(bytes, pos, n);
                        out.flush();
                        pos += n;
                    }

                    for (int i = 0; i < sizes.length; i++) {
                        assertFrame(in, new byte[]{(byte) (i + 1)});
                    }
                    assertEquals(expected.size(), received.size());
                    for (int i = 0; i < expected.size(); i++) {
                        assertArrayEquals("frame " + i + " (len=" + sizes[i] + ")", expected.get(i), received.get(i));
                    }
                }
            }
        });
    }

    @Test
    public void testFrameExceedingMaxRecvBufferClosesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicInteger delivered = new AtomicInteger();
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    delivered.incrementAndGet();
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.setMaxRecvBufferSize(16 * 1024);
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));

                // Case 0: frame whose wire size equals maxRecvBufferSize succeeds cleanly.
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    int exactPayloadLen = 16 * 1024 - 8; // 2-byte header + 2-byte ext len + 4-byte mask
                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    writeMaskedBinaryFrame(wire, patternedPayload(exactPayloadLen, 7), maskKey(7));
                    out.write(wire.toByteArray());
                    out.flush();

                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (delivered.get() < 1 && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertEquals("exact-cap frame must be delivered", 1, delivered.get());
                }

                // Case 1: frame 1 byte over maxRecvBufferSize closes the connection immediately.
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    writeMaskedBinaryFrame(wire, new byte[16 * 1024 - 7], maskKey(1));
                    writeAndAssertDisconnected(out, in, wire.toByteArray());
                }

                // Case 2: frame well over maxRecvBufferSize closes the connection immediately.
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    writeMaskedBinaryFrame(wire, new byte[20 * 1024], maskKey(2));
                    writeAndAssertDisconnected(out, in, wire.toByteArray());
                }

                // Case 3: negative 64-bit length (MSB set per malformed header).
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    wire.write(0x80 | WebSocketOpcode.BINARY);
                    wire.write(0x80 | 127);
                    // 0x8000000000000001L -> negative signed long
                    wire.write(0x80);
                    for (int i = 0; i < 6; i++) {
                        wire.write(0);
                    }
                    wire.write(1);
                    wire.write(new byte[]{1, 2, 3, 4});
                    writeAndAssertDisconnected(out, in, wire.toByteArray());
                }

                assertEquals(1, delivered.get());
                awaitLiveConnectionsZero(server);
            }
        });
    }

    @Test
    public void testHandlerCloseStopsDispatchingPipelinedFrames() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            byte[] ack = "only-first".getBytes(StandardCharsets.US_ASCII);
            AtomicInteger deliveries = new AtomicInteger();
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    deliveries.incrementAndGet();
                    try {
                        client.sendBinary(ack);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                    client.close();
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    // Both small frames arrive in the same 8 KiB read.
                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    writeMaskedBinaryFrame(wire, new byte[]{1, 2, 3}, maskKey(1));
                    writeMaskedBinaryFrame(wire, new byte[]{4, 5, 6}, maskKey(2));
                    out.write(wire.toByteArray());
                    out.flush();

                    assertFrame(in, ack);
                    assertEquals("server must send EOF right after the ack", -1, in.read());
                }
                awaitLiveConnectionsZero(server);
                assertEquals("trailing frame buffered behind client.close() must not be dispatched", 1, deliveries.get());
            }
        });
    }

    @Test
    public void testHandlerRuntimeExceptionClosesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    throw new RuntimeException("simulated handler failure");
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    writeMaskedBinaryFrame(wire, new byte[]{42}, maskKey(1));
                    out.write(wire.toByteArray());
                    out.flush();

                    assertDisconnected(in);
                }
                awaitLiveConnectionsZero(server);
            }
        });
    }

    @Test
    public void testPipelinedFramesLargerThanInitialBuffer() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            List<byte[]> received = new CopyOnWriteArrayList<>();
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    received.add(data);
                    try {
                        client.sendBinary(new byte[]{(byte) received.size()});
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    int[] sizes = {128 * 1024, 256 * 1024, 192 * 1024};
                    List<byte[]> expected = new ArrayList<>(sizes.length);
                    ByteArrayOutputStream wire = new ByteArrayOutputStream();
                    for (int i = 0; i < sizes.length; i++) {
                        byte[] payload = patternedPayload(sizes[i], i + 10);
                        expected.add(payload);
                        writeMaskedBinaryFrame(wire, payload, maskKey(i + 10));
                    }
                    out.write(wire.toByteArray());
                    out.flush();

                    for (int i = 0; i < sizes.length; i++) {
                        assertFrame(in, new byte[]{(byte) (i + 1)});
                    }
                    assertEquals(expected.size(), received.size());
                    for (int i = 0; i < expected.size(); i++) {
                        assertArrayEquals("large frame " + i, expected.get(i), received.get(i));
                    }
                }
            }
        });
    }

    @Test
    public void testPipelinedFramesNearInitialBufferSize() throws Exception {
        // Reproduces the 64 KiB recvBuffer + 8 KiB read overflow: pipelined 58,990-byte payloads
        // (58,998 wire bytes each) previously left 58,920 bytes buffered on frame 5 (6,616 bytes free),
        // overflowing when the next 8,192-byte read pulled the tail of frame 5 plus the head of frame 6.
        TestUtils.assertMemoryLeak(() -> {
            List<byte[]> received = new CopyOnWriteArrayList<>();
            TestWebSocketServer.WebSocketServerHandler handler = new TestWebSocketServer.WebSocketServerHandler() {
                @Override
                public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                    received.add(data);
                    try {
                        client.sendBinary(new byte[]{(byte) received.size()});
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
                server.start();
                assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                try (Socket socket = connect(server.getPort())) {
                    OutputStream out = socket.getOutputStream();
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    upgrade(out, in);

                    int frameCount = 8;
                    int payloadSize = 58_990;
                    List<byte[]> expected = new ArrayList<>(frameCount);
                    ByteArrayOutputStream wire = new ByteArrayOutputStream(frameCount * (payloadSize + 8));
                    for (int i = 0; i < frameCount; i++) {
                        byte[] payload = patternedPayload(payloadSize, i + 1);
                        expected.add(payload);
                        writeMaskedBinaryFrame(wire, payload, maskKey(i + 1));
                    }
                    out.write(wire.toByteArray());
                    out.flush();

                    for (int i = 0; i < frameCount; i++) {
                        assertFrame(in, new byte[]{(byte) (i + 1)});
                    }
                    assertEquals(frameCount, received.size());
                    for (int i = 0; i < frameCount; i++) {
                        assertArrayEquals("pipelined frame " + i, expected.get(i), received.get(i));
                    }
                }
            }
        });
    }

    private static void writeAndAssertDisconnected(OutputStream out, DataInputStream in, byte[] wire) {
        try {
            out.write(wire);
            out.flush();
            int b = in.read();
            assertEquals("expected server to close the connection", -1, b);
        } catch (IOException expected) {
            // Broken pipe / connection reset is also an immediate disconnect signal when the server closes early.
        }
    }

    private static void assertDisconnected(DataInputStream in) {
        try {
            int b = in.read();
            assertEquals("expected server to close the connection", -1, b);
        } catch (IOException expected) {
            // Connection reset is also an immediate disconnect signal when unread client bytes remain.
        }
    }

    private static void assertFrame(DataInputStream in, byte[] expectedPayload) throws IOException {
        assertEquals(0x80 | WebSocketOpcode.BINARY, in.readUnsignedByte());
        int lengthByte = in.readUnsignedByte();
        assertEquals(0, lengthByte & 0x80);
        int length = lengthByte & 0x7F;
        if (length == 126) {
            length = in.readUnsignedShort();
        } else if (length == 127) {
            long longLength = in.readLong();
            assertTrue(longLength <= Integer.MAX_VALUE);
            length = (int) longLength;
        }
        assertEquals(expectedPayload.length, length);
        byte[] payload = new byte[length];
        in.readFully(payload);
        assertArrayEquals(expectedPayload, payload);
    }

    private static void awaitLiveConnectionsZero(TestWebSocketServer server) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (server.liveConnectionCount() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals("server live connection count must drop to 0", 0, server.liveConnectionCount());
    }

    private static Socket connect(int port) throws IOException {
        Socket socket = new Socket();
        socket.setSoTimeout(5_000);
        socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 5_000);
        return socket;
    }

    private static byte[] maskKey(int seed) {
        return new byte[]{
                (byte) (0xA5 ^ seed),
                (byte) (0x3C + seed * 7),
                (byte) (0x71 + seed * 13),
                (byte) (0x19 ^ (seed * 31))
        };
    }

    private static byte[] patternedPayload(int size, int seed) {
        byte[] payload = new byte[size];
        for (int i = 0; i < size; i++) {
            payload[i] = (byte) ((i * 31 + seed) & 0xFF);
        }
        return payload;
    }

    private static void upgrade(OutputStream out, DataInputStream in) throws IOException {
        String request = "GET /write/v4 HTTP/1.1\r\n"
                + "Host: localhost\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                + "Sec-WebSocket-Version: 13\r\n"
                + "\r\n";
        out.write(request.getBytes(StandardCharsets.US_ASCII));
        out.flush();
        StringBuilder response = new StringBuilder();
        while (response.indexOf("\r\n\r\n") < 0) {
            int b = in.read();
            if (b < 0) {
                fail("server closed the connection during the upgrade [response=" + response + ']');
            }
            response.append((char) b);
        }
        assertTrue("upgrade rejected: " + response, response.toString().startsWith("HTTP/1.1 101"));
    }

    private static void writeMaskedBinaryFrame(ByteArrayOutputStream out, byte[] payload, byte[] mask) {
        int length = payload.length;
        out.write(0x80 | WebSocketOpcode.BINARY);
        if (length <= 125) {
            out.write(0x80 | length);
        } else if (length <= 0xFFFF) {
            out.write(0x80 | 126);
            out.write(length >>> 8);
            out.write(length & 0xFF);
        } else {
            out.write(0x80 | 127);
            for (int shift = 56; shift >= 0; shift -= 8) {
                out.write((int) (((long) length >>> shift) & 0xFF));
            }
        }
        out.write(mask, 0, 4);
        for (int i = 0; i < length; i++) {
            out.write(payload[i] ^ mask[i & 3]);
        }
    }
}
