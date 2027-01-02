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

import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.cutlass.qwp.client.QwpEgressFrames;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Real TLS 1.3 QuestDB QWP server for dynamic topology discovery integration testing.
 * Handles BOTH {@code /read/v1} (egress queries with {@code SERVER_INFO} role/zone, optional
 * Basic/Bearer auth enforcement, and per-node marker values) and {@code /write/v4} (managed
 * primary writes with {@code X-QWP-Managed-Format}, {@code X-QWP-Managed-Binding}, and
 * {@code STATUS_DURABLE_ACK}) on a single port, matching production QuestDB Enterprise.
 */
final class TestManagedQwpQueryServer implements Closeable {

    private static final byte[] WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11".getBytes(StandardCharsets.US_ASCII);

    private final Thread acceptThread;
    private final List<ClientConn> activeConns = new CopyOnWriteArrayList<>();
    private final String clusterId;
    private final Set<Thread> connThreads = new HashSet<>();
    private final Object lifecycleLock = new Object();
    private final String nodeId;
    private final long nodeMarkerValue;
    private final Set<SSLSocket> openSockets = new HashSet<>();
    private final AtomicInteger queryCount = new AtomicInteger();
    private final AtomicInteger readHandshakes = new AtomicInteger();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong seqTxnCounter = new AtomicLong();
    private final SSLServerSocket serverSocket;
    private final String tableName;
    private final AtomicInteger writeFramesReceived = new AtomicInteger();
    private final AtomicInteger writeHandshakes = new AtomicInteger();

    private volatile int batchCountPerQuery = 1;
    private volatile Runnable beforeQueryReplyHook;
    private volatile Runnable onReject421Hook;
    private volatile Runnable onRejectConnectionHook;
    private volatile String expectedAuthorizationHeader;
    private volatile String expectedBinding;
    private volatile boolean rejectConnections;
    private volatile String rejectReadUpgrade421Role;
    private volatile byte role;
    private volatile String zoneId;

    TestManagedQwpQueryServer(
            CertAndKey serverCert,
            String clusterId,
            String nodeId,
            byte role,
            String zoneId,
            long nodeMarkerValue,
            String tableName
    ) throws Exception {
        this.clusterId = clusterId;
        this.nodeId = nodeId;
        this.role = role;
        this.zoneId = zoneId;
        this.nodeMarkerValue = nodeMarkerValue;
        this.tableName = tableName;

        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("qwp", serverCert.privateKey, new char[0], new Certificate[]{serverCert.cert});
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, new char[0]);
        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(kmf.getKeyManagers(), null, new SecureRandom());

        // Pin explicitly to IPv4 loopback (127.0.0.1) so snapshots advertising 127.0.0.1 and the
        // AF_INET native Net transport always reach this listener under -Djava.net.preferIPv6Addresses=true.
        SSLServerSocket ss = (SSLServerSocket) ctx.getServerSocketFactory()
                .createServerSocket(0, 50, TestPorts.ipv4Loopback());
        try {
            ss.setEnabledProtocols(new String[]{"TLSv1.3"});
            ss.setSoTimeout(100);
            this.serverSocket = ss;
            this.acceptThread = new Thread(this::acceptLoop, "test-qwp-node-" + nodeMarkerValue);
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
        disconnectAll();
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

    void disconnectAll() {
        for (ClientConn conn : activeConns) {
            conn.closeQuietly();
        }
        activeConns.clear();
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

    long nodeMarkerValue() {
        return nodeMarkerValue;
    }

    int queryCount() {
        return queryCount.get();
    }

    int readHandshakes() {
        return readHandshakes.get();
    }

    void setBeforeQueryReplyHook(Runnable hook) {
        this.beforeQueryReplyHook = hook;
    }

    void setExpectedAuthorizationHeader(String expectedAuthHeader) {
        this.expectedAuthorizationHeader = expectedAuthHeader;
    }

    void setExpectedBinding(String binding) {
        this.expectedBinding = binding;
    }

    void setBatchCountPerQuery(int batchCountPerQuery) {
        this.batchCountPerQuery = Math.max(1, batchCountPerQuery);
    }

    void setRejectReadUpgrade421Role(String roleHeader) {
        this.rejectReadUpgrade421Role = roleHeader;
    }

    void setOnReject421Hook(Runnable hook) {
        this.onReject421Hook = hook;
    }

    void setOnRejectConnectionHook(Runnable hook) {
        this.onRejectConnectionHook = hook;
    }

    void setRejectConnections(boolean reject) {
        List<SSLSocket> socketsToClose = null;
        synchronized (lifecycleLock) {
            this.rejectConnections = reject;
            if (reject) {
                socketsToClose = new ArrayList<>(openSockets);
            }
        }
        if (reject) {
            disconnectAll();
            for (SSLSocket sock : socketsToClose) {
                closeQuietly(sock);
            }
        }
    }

    void setRole(byte role) {
        this.role = role;
    }

    void setZoneId(String zoneId) {
        this.zoneId = zoneId;
    }

    int writeFramesReceived() {
        return writeFramesReceived.get();
    }

    int writeHandshakes() {
        return writeHandshakes.get();
    }

    private static byte[] buildDurableAckPayload(String table, long txn) {
        byte[] tableBytes = table.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + 2 + 2 + tableBytes.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(WebSocketResponse.STATUS_DURABLE_ACK);
        buf.putShort((short) 1);
        buf.putShort((short) tableBytes.length);
        buf.put(tableBytes);
        buf.putLong(txn);
        return buf.array();
    }

    private static byte[] buildOkAckPayload(long seq, String table, long txn) {
        if (table == null) {
            ByteBuffer buf = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN);
            buf.put(WebSocketResponse.STATUS_OK);
            buf.putLong(seq);
            return buf.array();
        }
        byte[] tableBytes = table.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(1 + 8 + 2 + 2 + tableBytes.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        buf.put(WebSocketResponse.STATUS_OK);
        buf.putLong(seq);
        buf.putShort((short) 1);
        buf.putShort((short) tableBytes.length);
        buf.put(tableBytes);
        buf.putLong(txn);
        return buf.array();
    }

    private static byte[] buildServerInfoFrame(byte role, String clusterId, String nodeId, String zoneId) {
        int caps = zoneId != null ? QwpEgressMsgKind.CAP_ZONE : 0;
        byte[] clusterBytes = clusterId.getBytes(StandardCharsets.UTF_8);
        byte[] nodeBytes = nodeId.getBytes(StandardCharsets.UTF_8);
        byte[] zoneBytes = zoneId != null ? zoneId.getBytes(StandardCharsets.UTF_8) : null;
        QwpEgressFrames.Body body = new QwpEgressFrames.Body()
                .u8(QwpEgressMsgKind.SERVER_INFO)
                .u8(role)
                .i64(1L) // epoch
                .i32(caps)
                .i64(System.nanoTime())
                .u16(clusterBytes.length)
                .bytes(clusterBytes)
                .u16(nodeBytes.length)
                .bytes(nodeBytes);
        if (zoneBytes != null) {
            body.u16(zoneBytes.length).bytes(zoneBytes);
        }
        return body.toFrame();
    }

    private static String computeAccept(String secKey) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        sha1.update(secKey.getBytes(StandardCharsets.US_ASCII));
        sha1.update(WS_GUID);
        return Base64.getEncoder().encodeToString(sha1.digest());
    }

    private static byte[] readExact(InputStream in, int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) {
                throw new EOFException("EOF");
            }
            off += n;
        }
        return buf;
    }

    private static byte[] readHttpHeaders(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(512);
        int state = 0;
        while (true) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("EOF reading headers");
            }
            buf.write(b);
            if ((state == 0 && b == '\r')
                    || (state == 1 && b == '\n')
                    || (state == 2 && b == '\r')
                    || (state == 3 && b == '\n')) {
                state++;
                if (state == 4) {
                    return buf.toByteArray();
                }
            } else {
                state = (b == '\r') ? 1 : 0;
            }
        }
    }

    private static void sendServerFrame(OutputStream out, int opcode, byte[] payload) throws IOException {
        int len = payload.length;
        ByteArrayOutputStream frame = new ByteArrayOutputStream(len + 10);
        frame.write(0x80 | (opcode & 0x0F));
        if (len <= 125) {
            frame.write(len);
        } else if (len <= 65535) {
            frame.write(126);
            frame.write((len >>> 8) & 0xFF);
            frame.write(len & 0xFF);
        } else {
            frame.write(127);
            for (int i = 7; i >= 0; i--) {
                frame.write((int) (((long) len >>> (i * 8)) & 0xFFL));
            }
        }
        frame.write(payload);
        out.write(frame.toByteArray());
        out.flush();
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
                if (rejectConnections) {
                    Runnable hook = onRejectConnectionHook;
                    if (hook != null && running.get()) {
                        hook.run();
                    }
                    closeQuietly(sock);
                    continue;
                }
                Thread worker = new Thread(() -> handleConn(sock), "test-qwp-node-conn");
                worker.setDaemon(true);
                boolean started;
                synchronized (lifecycleLock) {
                    started = running.get() && !rejectConnections;
                    if (started) {
                        openSockets.add(sock);
                        connThreads.add(worker);
                        worker.start();
                    }
                }
                if (!started) {
                    Runnable hook = onRejectConnectionHook;
                    if (hook != null && running.get()) {
                        hook.run();
                    }
                    closeQuietly(sock);
                }
            } catch (SocketTimeoutException ignored) {
            } catch (IOException ignored) {
            }
        }
    }

    private void handleConn(SSLSocket sock) {
        ClientConn conn = null;
        try {
            sock.setSoTimeout(5_000);
            sock.startHandshake();
            BufferedInputStream in = new BufferedInputStream(sock.getInputStream(), 8192);
            OutputStream out = sock.getOutputStream();

            byte[] hdrBytes = readHttpHeaders(in);
            String req = new String(hdrBytes, StandardCharsets.US_ASCII);
            String[] lines = req.substring(0, req.length() - 4).split("\r\n", -1);
            String[] reqParts = lines[0].split(" ");
            String path = reqParts.length >= 2 ? reqParts[1] : "";

            Map<String, String> headers = new LinkedHashMap<>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon > 0) {
                    headers.put(lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT),
                            lines[i].substring(colon + 1).trim());
                }
            }

            String expectedAuth = expectedAuthorizationHeader;
            if (expectedAuth != null && !expectedAuth.equals(headers.get("authorization"))) {
                out.write("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                out.flush();
                sock.close();
                return;
            }

            String secKey = headers.get("sec-websocket-key");
            String accept = computeAccept(secKey);

            if (path.startsWith("/read")) {
                readHandshakes.incrementAndGet();
                String reject421Role = rejectReadUpgrade421Role;
                if (reject421Role != null) {
                    Runnable hook = onReject421Hook;
                    if (hook != null) {
                        hook.run();
                    }
                    out.write(("HTTP/1.1 421 Misdirected Request\r\n"
                            + "X-QuestDB-Role: " + reject421Role + "\r\n"
                            + "Content-Length: 0\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    sock.close();
                    return;
                }
                String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n"
                        + "X-QWP-Version: " + QwpConstants.VERSION + "\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();

                if (!running.get() || rejectConnections) {
                    return;
                }
                conn = new ClientConn(sock, out);
                activeConns.add(conn);
                if (!running.get() || rejectConnections) {
                    return;
                }
                conn.sendBinary(buildServerInfoFrame(role, clusterId, nodeId, zoneId));
                serveReadLoop(sock, in, conn);
            } else {
                writeHandshakes.incrementAndGet();
                String binding = headers.get("x-qwp-managed-binding");
                String exp = expectedBinding;
                if (exp != null && !exp.equals(binding)) {
                    out.write(("HTTP/1.1 409 Conflict\r\nX-QWP-Managed-Format: mc/1\r\n"
                            + "X-QWP-Managed-Reason: endpoint_reuse\r\nContent-Length: 0\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    sock.close();
                    return;
                }
                StringBuilder resp = new StringBuilder(512);
                resp.append("HTTP/1.1 101 Switching Protocols\r\n")
                        .append("Upgrade: websocket\r\n")
                        .append("Connection: Upgrade\r\n")
                        .append("Sec-WebSocket-Accept: ").append(accept).append("\r\n")
                        .append("X-QWP-Version: ").append(QwpConstants.VERSION).append("\r\n")
                        .append("X-QWP-Durable-Ack: enabled\r\n");
                if (binding != null) {
                    resp.append("X-QWP-Managed-Format: mc/1\r\n")
                            .append("X-QWP-Managed-Binding: ").append(binding).append("\r\n")
                            .append("X-QWP-Request-Durable-Ack: true\r\n");
                }
                resp.append("\r\n");
                out.write(resp.toString().getBytes(StandardCharsets.US_ASCII));
                out.flush();

                if (!running.get() || rejectConnections) {
                    return;
                }
                conn = new ClientConn(sock, out);
                activeConns.add(conn);
                if (!running.get() || rejectConnections) {
                    return;
                }
                serveWriteLoop(sock, in, conn);
            }
        } catch (Exception ignored) {
            closeQuietly(sock);
        } finally {
            if (conn != null) {
                activeConns.remove(conn);
                conn.closeQuietly();
            } else {
                closeQuietly(sock);
            }
            synchronized (lifecycleLock) {
                openSockets.remove(sock);
                connThreads.remove(Thread.currentThread());
            }
        }
    }

    private void serveReadLoop(SSLSocket sock, InputStream in, ClientConn conn) throws IOException {
        sock.setSoTimeout(200);
        while (running.get() && !conn.closed.get()) {
            try {
                byte[] frame = readBinaryOrHandleControl(in, conn);
                if (frame == null) {
                    return;
                }
                if (frame.length == 0) {
                    continue;
                }
                // Client sends a 12-byte QWP header before QUERY_REQUEST? No — check QwpEgressFrames.parseQueryRequest!
                // Wait: QwpEgressIoThread sends raw QUERY_REQUEST payload starting with msg_kind (or with 12-byte header).
                int off = 0;
                if (frame.length >= QwpConstants.HEADER_SIZE
                        && frame[0] == 'Q' && frame[1] == 'W' && frame[2] == 'P' && frame[3] == '1') {
                    off = QwpConstants.HEADER_SIZE;
                }
                if (off >= frame.length || frame[off] != QwpEgressMsgKind.QUERY_REQUEST) {
                    continue;
                }
                byte[] payload = off == 0 ? frame : java.util.Arrays.copyOfRange(frame, off, frame.length);
                QwpEgressFrames.QueryRequest req = QwpEgressFrames.parseQueryRequest(payload);
                queryCount.incrementAndGet();
                Runnable hook = beforeQueryReplyHook;
                if (hook != null) {
                    hook.run();
                }
                int batches = batchCountPerQuery;
                for (int b = 0; b < batches; b++) {
                    conn.sendBinary(QwpEgressFrames.resultBatchOfLongs(req.requestId, b, nodeMarkerValue));
                }
                conn.sendBinary(QwpEgressFrames.resultEnd(req.requestId, batches, batches).toFrame());
            } catch (SocketTimeoutException ignored) {
            }
        }
    }

    private void serveWriteLoop(SSLSocket sock, InputStream in, ClientConn conn) throws IOException {
        long seq = 0L;
        sock.setSoTimeout(200);
        while (running.get() && !conn.closed.get()) {
            try {
                byte[] frame = readBinaryOrHandleControl(in, conn);
                if (frame == null) {
                    return;
                }
                if (frame.length == 0) {
                    continue;
                }
                writeFramesReceived.incrementAndGet();
                long txn = seqTxnCounter.incrementAndGet();
                conn.sendBinary(buildOkAckPayload(seq++, tableName, txn));
                if (tableName != null) {
                    conn.sendBinary(buildDurableAckPayload(tableName, txn));
                }
            } catch (SocketTimeoutException ignored) {
            }
        }
    }

    private byte[] readBinaryOrHandleControl(InputStream in, ClientConn conn) throws IOException {
        int b0 = in.read();
        if (b0 < 0) {
            return null;
        }
        int b1 = in.read();
        if (b1 < 0) {
            return null;
        }
        int opcode = b0 & 0x0F;
        boolean masked = (b1 & 0x80) != 0;
        int len = b1 & 0x7F;
        if (len == 126) {
            len = ((in.read() & 0xFF) << 8) | (in.read() & 0xFF);
        } else if (len == 127) {
            long l = 0;
            for (int i = 0; i < 8; i++) {
                l = (l << 8) | (in.read() & 0xFFL);
            }
            len = (int) l;
        }
        byte[] mask = masked ? readExact(in, 4) : null;
        byte[] body = readExact(in, len);
        if (mask != null) {
            for (int i = 0; i < body.length; i++) {
                body[i] = (byte) (body[i] ^ mask[i & 3]);
            }
        }
        if (opcode == 0x8) {
            return null;
        }
        if (opcode == 0x9) {
            conn.sendFrame(0xA, body);
            return new byte[0];
        }
        if (opcode == 0xA) {
            return new byte[0];
        }
        if (opcode == 0x2) {
            return body;
        }
        return new byte[0];
    }

    private static final class ClientConn {
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final OutputStream out;
        private final SSLSocket sock;

        ClientConn(SSLSocket sock, OutputStream out) {
            this.sock = sock;
            this.out = out;
        }

        void closeQuietly() {
            closed.set(true);
            try {
                sock.close();
            } catch (IOException ignored) {
            }
        }

        synchronized void sendBinary(byte[] payload) {
            sendFrame(0x2, payload);
        }

        synchronized void sendFrame(int opcode, byte[] payload) {
            if (closed.get()) {
                return;
            }
            try {
                sendServerFrame(out, opcode, payload);
            } catch (IOException e) {
                closeQuietly();
            }
        }
    }
}
