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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real TLS 1.3 managed QWP primary server for integration testing:
 * validates and echoes {@code X-QWP-Managed-Format: mc/1}, {@code X-QWP-Managed-Binding},
 * and {@code X-QWP-Request-Durable-Ack: true}, emits {@code STATUS_OK} and controllable
 * {@code STATUS_DURABLE_ACK} frames, and supports simulating silent legacy downgrade,
 * {@code endpoint_reuse} binding mismatch, slow handshakes, and quorum-loss durable-ACK stalls.
 */
final class TestManagedQwpServer implements Closeable {

    private static final byte[] WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11".getBytes(StandardCharsets.US_ASCII);

    private final List<ClientConn> activeConns = new CopyOnWriteArrayList<>();
    private final AtomicInteger binaryFramesReceived = new AtomicInteger();
    private final Set<Thread> connThreads = new HashSet<>();
    private final AtomicInteger handshakesAccepted = new AtomicInteger();
    private final AtomicInteger handshakesSeen = new AtomicInteger();
    private final Object lifecycleLock = new Object();
    private final Set<SSLSocket> openSockets = new HashSet<>();
    private final AtomicLong seqTxnCounter = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final SSLServerSocket serverSocket;
    private final Thread acceptThread;
    private final String tableName;

    private volatile String expectedBinding;
    private volatile String overrideEchoBinding;
    private volatile boolean omitManagedHeaders;
    private volatile boolean holdDurableAcks;
    private volatile long handshakeDelayMs;
    private volatile String lastReceivedBinding;
    private volatile Map<String, String> lastRequestHeaders;

    TestManagedQwpServer(CertAndKey serverCert, String tableName) throws Exception {
        this.tableName = tableName;
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("qwp", serverCert.privateKey, new char[0], new Certificate[]{serverCert.cert});
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, new char[0]);
        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(kmf.getKeyManagers(), null, new SecureRandom());

        // Pin explicitly to IPv4 loopback (127.0.0.1) so managed bindings advertising 127.0.0.1 and
        // the AF_INET native Net transport always reach this listener under -Djava.net.preferIPv6Addresses=true.
        SSLServerSocket ss = (SSLServerSocket) ctx.getServerSocketFactory()
                .createServerSocket(0, 50, TestPorts.ipv4Loopback());
        try {
            ss.setEnabledProtocols(new String[]{"TLSv1.3"});
            ss.setSoTimeout(100);
            this.serverSocket = ss;
            this.acceptThread = new Thread(this::acceptLoop, "test-managed-qwp-accept");
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        } catch (Throwable t) {
            try {
                ss.close();
            } catch (IOException suppressed) {
                t.addSuppressed(suppressed);
            }
            throw t;
        }
    }

    InetAddress getBindAddress() {
        return serverSocket.getInetAddress();
    }

    int getPort() {
        return serverSocket.getLocalPort();
    }

    boolean hasLiveThreads() {
        if (acceptThread.isAlive()) {
            return true;
        }
        synchronized (lifecycleLock) {
            for (Thread worker : connThreads) {
                if (worker.isAlive()) {
                    return true;
                }
            }
        }
        return false;
    }

    int openSocketCount() {
        synchronized (lifecycleLock) {
            return openSockets.size();
        }
    }

    void setExpectedBinding(String binding) {
        this.expectedBinding = binding;
    }

    void setOverrideEchoBinding(String wrongBinding) {
        this.overrideEchoBinding = wrongBinding;
    }

    void setOmitManagedHeaders(boolean omit) {
        this.omitManagedHeaders = omit;
    }

    void setHoldDurableAcks(boolean hold) {
        this.holdDurableAcks = hold;
        if (!hold) {
            releaseAllHeldDurableAcks();
        }
    }

    void setHandshakeDelayMs(long delayMs) {
        this.handshakeDelayMs = delayMs;
    }

    void releaseAllHeldDurableAcks() {
        long currentTxn = seqTxnCounter.get();
        if (currentTxn <= 0L) {
            return;
        }
        byte[] durableFrame = buildDurableAckPayload(tableName, currentTxn);
        for (ClientConn conn : activeConns) {
            conn.sendBinary(durableFrame);
        }
    }

    void disconnectAllClients() {
        for (ClientConn conn : activeConns) {
            conn.closeQuietly();
        }
        activeConns.clear();
    }

    int handshakesSeen() {
        return handshakesSeen.get();
    }

    int handshakesAccepted() {
        return handshakesAccepted.get();
    }

    int binaryFramesReceived() {
        return binaryFramesReceived.get();
    }

    int liveConnectionCount() {
        return activeConns.size();
    }

    String lastReceivedBinding() {
        return lastReceivedBinding;
    }

    /**
     * The headers of the last upgrade request, with names in lower case.
     */
    Map<String, String> lastRequestHeaders() {
        return lastRequestHeaders;
    }

    @Override
    public void close() {
        synchronized (lifecycleLock) {
            running.set(false);
        }
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        // Join acceptThread first so no new sockets or worker threads can be registered after this point.
        TestWebSocketServer.joinUninterruptibly(acceptThread, 5_000L);
        // Snapshot sockets and workers BEFORE closing any socket so woken workers cannot remove themselves
        // from connThreads in finally and slip past joinUninterruptibly().
        List<SSLSocket> socketsToClose;
        List<Thread> workersToJoin;
        synchronized (lifecycleLock) {
            socketsToClose = new ArrayList<>(openSockets);
            workersToJoin = new ArrayList<>(connThreads);
        }
        disconnectAllClients();
        for (SSLSocket sock : socketsToClose) {
            closeQuietly(sock);
        }
        for (Thread worker : workersToJoin) {
            worker.interrupt();
        }
        for (Thread worker : workersToJoin) {
            TestWebSocketServer.joinUninterruptibly(worker, 5_000L);
        }
    }

    private static void closeQuietly(SSLSocket sock) {
        try {
            sock.close();
        } catch (IOException ignored) {
        }
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                SSLSocket sock = (SSLSocket) serverSocket.accept();
                Thread worker = new Thread(() -> handleClient(sock), "test-managed-qwp-conn");
                worker.setDaemon(true);
                boolean started;
                synchronized (lifecycleLock) {
                    started = running.get();
                    if (started) {
                        openSockets.add(sock);
                        connThreads.add(worker);
                        worker.start();
                    }
                }
                if (!started) {
                    closeQuietly(sock);
                }
            } catch (SocketTimeoutException ignored) {
            } catch (IOException ignored) {
            }
        }
    }

    private void handleClient(SSLSocket socket) {
        ClientConn conn = null;
        try {
            socket.setSoTimeout(5_000);
            socket.startHandshake();

            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 16384);
            OutputStream out = socket.getOutputStream();

            byte[] headerBytes = readHttpHeaders(in);
            handshakesSeen.incrementAndGet();
            long delay = handshakeDelayMs;
            if (delay > 0L) {
                long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay);
                while (running.get()) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        break;
                    }
                    long sleepMs = Math.min(50L, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
                    Thread.sleep(sleepMs);
                }
                if (!running.get()) {
                    return;
                }
            }
            String req = new String(headerBytes, StandardCharsets.US_ASCII);
            String[] lines = req.substring(0, req.length() - 4).split("\r\n", -1);
            Map<String, String> headers = new LinkedHashMap<>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon > 0) {
                    headers.put(
                            lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT),
                            lines[i].substring(colon + 1).trim()
                    );
                }
            }

            String secKey = headers.get("sec-websocket-key");
            String reqFormat = headers.get("x-qwp-managed-format");
            String reqBinding = headers.get("x-qwp-managed-binding");
            String reqDurable = headers.get("x-qwp-request-durable-ack");
            lastReceivedBinding = reqBinding;
            lastRequestHeaders = headers;

            if (secKey == null) {
                out.write("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                out.flush();
                socket.close();
                return;
            }

            if (expectedBinding != null && overrideEchoBinding == null && !omitManagedHeaders) {
                if (!StrictMc1Json.FORMAT_MC1.equals(reqFormat)
                        || !expectedBinding.equals(reqBinding)
                        || !"true".equals(reqDurable)) {
                    out.write("HTTP/1.1 403 Forbidden\r\nX-QuestDB-Error-Code: binding_unverified\r\nContent-Length: 0\r\n\r\n"
                            .getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    socket.close();
                    return;
                }
            }

            String accept = computeAccept(secKey);
            StringBuilder resp = new StringBuilder();
            resp.append("HTTP/1.1 101 Switching Protocols\r\n");
            resp.append("Upgrade: websocket\r\n");
            resp.append("Connection: Upgrade\r\n");
            resp.append("Sec-WebSocket-Accept: ").append(accept).append("\r\n");
            resp.append("X-QWP-Version: 1\r\n");
            String reqOwnedBy = headers.get("x-qwp-owned-by");
            if (reqOwnedBy != null) {
                resp.append("X-QWP-Owned-By: ").append(reqOwnedBy).append("\r\n");
            }
            if (!omitManagedHeaders) {
                String echoBinding = overrideEchoBinding != null ? overrideEchoBinding : reqBinding;
                resp.append("X-QWP-Managed-Format: mc/1\r\n");
                resp.append("X-QWP-Managed-Binding: ").append(echoBinding).append("\r\n");
                resp.append("X-QWP-Request-Durable-Ack: true\r\n");
                resp.append("X-QWP-Durable-Ack: enabled\r\n");
            } else {
                resp.append("X-QWP-Durable-Ack: enabled\r\n");
            }
            resp.append("\r\n");
            conn = new ClientConn(socket, out);
            synchronized (out) {
                activeConns.add(conn);
                if (!running.get() || conn.closed.get()) {
                    conn.closed.set(true);
                    return;
                }
                handshakesAccepted.incrementAndGet();
                try {
                    out.write(resp.toString().getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                } catch (IOException e) {
                    conn.closed.set(true);
                    handshakesAccepted.decrementAndGet();
                    throw e;
                }
            }
            socket.setSoTimeout(200);

            long wireSeq = 0L;
            while (running.get() && !conn.closed.get()) {
                int b0;
                try {
                    b0 = in.read();
                } catch (SocketTimeoutException ignored) {
                    continue;
                }
                if (b0 < 0) {
                    break;
                }
                int b1 = in.read();
                if (b1 < 0) {
                    break;
                }
                int opcode = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                long len = b1 & 0x7F;
                if (len == 126) {
                    len = ((in.read() & 0xFF) << 8) | (in.read() & 0xFF);
                } else if (len == 127) {
                    len = 0;
                    for (int i = 0; i < 8; i++) {
                        len = (len << 8) | (in.read() & 0xFFL);
                    }
                }
                byte[] mask = new byte[4];
                if (masked) {
                    readFully(in, mask);
                }
                byte[] payload = new byte[(int) len];
                readFully(in, payload);
                if (masked) {
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] ^= mask[i & 3];
                    }
                }
                if (opcode == 0x8) {
                    break;
                }
                if (opcode == 0x9) {
                    conn.sendFrame(0xA, payload);
                    if (!holdDurableAcks && seqTxnCounter.get() > 0L) {
                        conn.sendBinary(buildDurableAckPayload(tableName, seqTxnCounter.get()));
                    }
                    continue;
                }
                if (opcode == 0x2) {
                    binaryFramesReceived.incrementAndGet();
                    long txn = seqTxnCounter.incrementAndGet();
                    conn.sendBinary(buildStatusOkPayload(wireSeq++, tableName, txn));
                    if (!holdDurableAcks) {
                        conn.sendBinary(buildDurableAckPayload(tableName, txn));
                    }
                }
            }
        } catch (Exception ignored) {
        } finally {
            if (conn != null) {
                activeConns.remove(conn);
                conn.closeQuietly();
            } else {
                closeQuietly(socket);
            }
            synchronized (lifecycleLock) {
                openSockets.remove(socket);
                connThreads.remove(Thread.currentThread());
            }
        }
    }

    private static byte[] buildStatusOkPayload(long wireSeq, String table, long seqTxn) {
        byte[] nameBytes = table.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + 8 + 2 + 2 + nameBytes.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(WebSocketResponse.STATUS_OK);
        buf.putLong(wireSeq);
        buf.putShort((short) 1);
        buf.putShort((short) nameBytes.length);
        buf.put(nameBytes);
        buf.putLong(seqTxn);
        return buf.array();
    }

    private static byte[] buildDurableAckPayload(String table, long seqTxn) {
        byte[] nameBytes = table.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + 2 + 2 + nameBytes.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(WebSocketResponse.STATUS_DURABLE_ACK);
        buf.putShort((short) 1);
        buf.putShort((short) nameBytes.length);
        buf.put(nameBytes);
        buf.putLong(seqTxn);
        return buf.array();
    }

    private static String computeAccept(String key) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        sha1.update(key.getBytes(StandardCharsets.US_ASCII));
        sha1.update(WS_GUID);
        return Base64.getEncoder().encodeToString(sha1.digest());
    }

    private static byte[] readHttpHeaders(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(1024);
        int state = 0;
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("EOF in QWP HTTP headers");
            }
            buf.write(b);
            if (state == 0 && b == '\r') state = 1;
            else if (state == 1 && b == '\n') state = 2;
            else if (state == 2 && b == '\r') state = 3;
            else if (state == 3 && b == '\n') return buf.toByteArray();
            else state = (b == '\r') ? 1 : 0;
        }
    }

    private static void readFully(InputStream in, byte[] dst) throws IOException {
        int off = 0;
        while (off < dst.length) {
            int n = in.read(dst, off, dst.length - off);
            if (n < 0) throw new EOFException();
            off += n;
        }
    }

    private static final class ClientConn {
        final AtomicBoolean closed = new AtomicBoolean(false);
        final OutputStream out;
        final SSLSocket socket;

        ClientConn(SSLSocket socket, OutputStream out) {
            this.socket = socket;
            this.out = out;
        }

        void sendBinary(byte[] payload) {
            sendFrame(0x2, payload);
        }

        void sendFrame(int opcode, byte[] payload) {
            if (closed.get()) return;
            try {
                int len = payload.length;
                ByteArrayOutputStream frame = new ByteArrayOutputStream(len + 4);
                frame.write(0x80 | (opcode & 0x0F));
                if (len < 126) {
                    frame.write(len);
                } else {
                    frame.write(126);
                    frame.write((len >> 8) & 0xFF);
                    frame.write(len & 0xFF);
                }
                frame.write(payload);
                synchronized (out) {
                    if (closed.get()) return;
                    out.write(frame.toByteArray());
                    out.flush();
                }
            } catch (IOException e) {
                closeQuietly();
            }
        }

        void closeQuietly() {
            closed.set(true);
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }
}
