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

import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Real TLS 1.3 mutual-TLS {@code C5}-wire-faithful {@code WSS /v1/discovery} test server.
 */
final class TestC5DiscoveryServer implements Closeable {

    private static final Set<String> ALLOWED_HEADERS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            "host",
            "upgrade",
            "connection",
            "sec-websocket-key",
            "sec-websocket-version",
            "x-questdb-authority",
            "x-questdb-identity",
            "x-request-id"
    )));
    private static final byte[] WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11".getBytes(StandardCharsets.US_ASCII);

    private final List<WatchSession> activeWatches = new CopyOnWriteArrayList<>();
    private final Set<String> allowedSans = Collections.synchronizedSet(new HashSet<>());
    private final String authorityId;
    private final AtomicInteger lookupCount = new AtomicInteger();
    private final AtomicInteger refusedSessionCount = new AtomicInteger();
    private final AtomicInteger refusedWatchCount = new AtomicInteger();
    private final Set<String> revokedSans = Collections.synchronizedSet(new HashSet<>());
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final SSLServerSocket serverSocket;
    private final Map<String, AtomicInteger> sessionsByIdentity = new ConcurrentHashMap<>();
    private final Object stateLock = new Object();
    private final Map<String, AtomicInteger> watchesByIdentity = new ConcurrentHashMap<>();
    private final Thread acceptThread;

    private volatile DiscoveryState discoveryState = new DiscoveryState(false, null, null);
    private volatile String lastObservedIdentity;
    private volatile int maxSessionsPerIdentity = Integer.MAX_VALUE;
    private volatile int maxWatchesPerIdentity = Integer.MAX_VALUE;
    private volatile String streamId = "c5-stream-1";

    TestC5DiscoveryServer(
            CertAndKey serverCert,
            CertAndKey clientCa,
            String authorityId,
            String... allowedSanList
    ) throws Exception {
        this.authorityId = authorityId;
        this.allowedSans.addAll(Arrays.asList(allowedSanList));

        SSLContext ctx = buildServerSslContext(serverCert, clientCa);
        this.serverSocket = (SSLServerSocket) ctx.getServerSocketFactory()
                .createServerSocket(0, 50, InetAddress.getLoopbackAddress());
        this.serverSocket.setEnabledProtocols(new String[]{"TLSv1.3"});
        this.serverSocket.setNeedClientAuth(true);
        this.serverSocket.setSoTimeout(100);

        this.acceptThread = new Thread(this::acceptLoop, "test-c5-discovery-accept");
        this.acceptThread.setDaemon(true);
        this.acceptThread.start();
    }

    int activeWatchCount() {
        int count = 0;
        for (WatchSession w : activeWatches) {
            if (!w.closed.get() && w.snapshotSent) {
                count++;
            }
        }
        return count;
    }

    @Override
    public void close() {
        running.set(false);
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        for (WatchSession w : activeWatches) {
            w.closeQuietly();
        }
        activeWatches.clear();
        try {
            acceptThread.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    int getPort() {
        return serverSocket.getLocalPort();
    }

    String lastObservedIdentity() {
        return lastObservedIdentity;
    }

    int lookupCount() {
        return lookupCount.get();
    }

    int refusedSessionCount() {
        return refusedSessionCount.get();
    }

    int refusedWatchCount() {
        return refusedWatchCount.get();
    }

    void revokeIdentity(String san) {
        revokedSans.add(san);
        for (WatchSession w : activeWatches) {
            if (san.equals(w.provenSan)) {
                w.closeWithCode(1008);
            }
        }
    }

    void sendPingToAllWatches(byte[] payload) {
        for (WatchSession w : activeWatches) {
            w.sendPing(payload);
        }
    }

    void sendResnapshotToAllWatches(String reason) {
        for (WatchSession w : activeWatches) {
            w.sendResnapshotAndClose(reason);
        }
    }

    /**
     * Limits what one identity can have open at a time, as the coordinator does. A watch counts as a session too.
     */
    void setLimitsPerIdentity(int maxSessions, int maxWatches) {
        maxSessionsPerIdentity = maxSessions;
        maxWatchesPerIdentity = maxWatches;
    }

    void setQuorumUnavailable(boolean unavailable) {
        synchronized (stateLock) {
            DiscoveryState cur = discoveryState;
            discoveryState = new DiscoveryState(unavailable, cur.cursor, cur.state);
        }
        if (unavailable) {
            for (WatchSession w : activeWatches) {
                w.sendResnapshotAndClose("authority_unavailable");
            }
        }
    }

    void setState(ManagedCursor cursor, LookupResult state) {
        ManagedCursor prev;
        boolean unavailable;
        synchronized (stateLock) {
            DiscoveryState cur = discoveryState;
            prev = cur.cursor;
            unavailable = cur.quorumUnavailable;
            discoveryState = new DiscoveryState(unavailable, cursor, state);
        }
        if (prev != null && !unavailable) {
            for (WatchSession w : activeWatches) {
                w.sendEvent(streamId, prev, cursor, state);
            }
        }
    }

    static SSLContext buildServerSslContext(CertAndKey serverCert, CertAndKey clientCa) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("server", serverCert.privateKey, new char[0], new Certificate[]{serverCert.cert});
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, new char[0]);

        KeyStore ts = KeyStore.getInstance("PKCS12");
        ts.load(null, null);
        ts.setCertificateEntry("client-ca", clientCa.cert);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);

        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static boolean acquire(Map<String, AtomicInteger> openByIdentity, String identity, int max) {
        AtomicInteger open = openByIdentity.computeIfAbsent(identity, k -> new AtomicInteger());
        if (open.incrementAndGet() > max) {
            open.decrementAndGet();
            return false;
        }
        return true;
    }

    private static String computeAccept(String secKey) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        sha1.update(secKey.getBytes(StandardCharsets.US_ASCII));
        sha1.update(WS_GUID);
        return Base64.getEncoder().encodeToString(sha1.digest());
    }

    private static Map<String, Object> encodeProjection(LookupResult state) {
        Map<String, Object> proj = new LinkedHashMap<>();
        if (state.isActive()) {
            proj.put("outcome", "active");
            proj.put("binding", state.binding().toJsonMap());
        } else if (state.isNoActive()) {
            proj.put("outcome", "no_active");
            proj.put("reason", state.reason());
        } else if (state.isRefused()) {
            proj.put("outcome", "binding_refused");
            proj.put("reason", state.errorCode());
        } else {
            proj.put("outcome", "no_active");
            proj.put("reason", "none");
        }
        return proj;
    }

    private static String encodeErrorReply(String reqId, String code) {
        Map<String, Object> err = new LinkedHashMap<>();
        err.put("code", code);
        err.put("operation_id", null);
        err.put("retry_after_ms", null);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("error", err);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static String encodeSnapshotFrame(String reqId, ManagedCursor cursor, LookupResult state) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("kind", "snapshot");
        m.put("cursor", cursor.toJsonMap());
        m.put("projection", encodeProjection(state));
        return StrictMc1Json.encodeCanonical(m);
    }

    private static String encodeUnavailableReply(String reqId, String reason) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("outcome", "unavailable");
        m.put("cursor", null);
        m.put("binding", null);
        m.put("reason", reason);
        return StrictMc1Json.encodeCanonical(m);
    }

    /**
     * Returns the identity the certificate proves, or {@code null}. Like the coordinator, compares the header
     * with the certificate's DNS and URI SANs byte for byte, and without a header needs a single SAN.
     */
    private static String provenSan(X509Certificate leaf, String identityHeader) throws CertificateParsingException {
        Set<String> sans = new HashSet<>();
        Collection<List<?>> names = leaf.getSubjectAlternativeNames();
        if (names != null) {
            for (List<?> name : names) {
                int type = (Integer) name.get(0);
                if (type == 2 || type == 6) {
                    sans.add((String) name.get(1));
                }
            }
        }
        if (identityHeader != null) {
            return sans.contains(identityHeader) ? identityHeader : null;
        }
        return sans.size() == 1 ? sans.iterator().next() : null;
    }

    private static byte[] readExact(InputStream in, int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) {
                throw new EOFException("unexpected EOF");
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
                throw new EOFException("EOF before HTTP headers complete");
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

    private static String readMaskedClientTextFrame(InputStream in, OutputStream out) throws IOException {
        while (true) {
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
            byte[] payload = readExact(in, len);
            if (mask != null) {
                for (int i = 0; i < payload.length; i++) {
                    payload[i] = (byte) (payload[i] ^ mask[i & 3]);
                }
            }
            if (opcode == 0x8) {
                return null;
            }
            if (opcode == 0x9) {
                sendServerFrame(out, 0xA, payload);
                continue;
            }
            if (opcode == 0xA) {
                continue;
            }
            if (opcode == 0x1) {
                return new String(payload, StandardCharsets.UTF_8);
            }
        }
    }

    private static void sendClose(OutputStream out, int code) throws IOException {
        byte[] payload = new byte[]{(byte) ((code >>> 8) & 0xFF), (byte) (code & 0xFF)};
        sendServerFrame(out, 0x8, payload);
    }

    private static synchronized void sendServerFrame(OutputStream out, int opcode, byte[] payload) throws IOException {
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

    private static void writeHttpError(OutputStream out, int status, String code) throws IOException {
        byte[] body = encodeErrorReply(null, code).getBytes(StandardCharsets.UTF_8);
        String resp = "HTTP/1.1 " + status + " Error\r\n"
                + "Content-Type: application/json\r\n"
                + "Content-Length: " + body.length + "\r\n\r\n";
        out.write(resp.getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                SSLSocket client = (SSLSocket) serverSocket.accept();
                Thread worker = new Thread(() -> handleClient(client), "test-c5-discovery-conn");
                worker.setDaemon(true);
                worker.start();
            } catch (SocketTimeoutException ignored) {
                // check running
            } catch (IOException ignored) {
            }
        }
    }

    private String encodeLookupReply(String reqId) {
        DiscoveryState snap = discoveryState;
        if (snap.quorumUnavailable || snap.state == null || snap.cursor == null) {
            return encodeUnavailableReply(reqId, "authority_unavailable");
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        if (snap.state.isActive()) {
            m.put("outcome", "active");
            m.put("cursor", snap.cursor.toJsonMap());
            m.put("binding", snap.state.binding().toJsonMap());
            m.put("reason", "none");
        } else if (snap.state.isNoActive()) {
            m.put("outcome", "no_active");
            m.put("cursor", snap.cursor.toJsonMap());
            m.put("binding", null);
            m.put("reason", snap.state.reason());
        } else if (snap.state.isRefused()) {
            m.put("outcome", "refused");
            m.put("cursor", null);
            m.put("binding", null);
            m.put("reason", "binding_unverified");
        } else {
            return encodeUnavailableReply(reqId, "authority_unavailable");
        }
        return StrictMc1Json.encodeCanonical(m);
    }

    private void handleClient(SSLSocket socket) {
        String sessionIdentity = null;
        try {
            socket.setSoTimeout(5_000);
            socket.startHandshake();
            Certificate[] peerCerts = socket.getSession().getPeerCertificates();
            X509Certificate leaf = (X509Certificate) peerCerts[0];

            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 8192);
            OutputStream out = socket.getOutputStream();

            byte[] headerBytes = readHttpHeaders(in);
            String req = new String(headerBytes, StandardCharsets.US_ASCII);
            String[] lines = req.substring(0, req.length() - 4).split("\r\n", -1);
            String[] reqLine = lines[0].split(" ");
            if (reqLine.length < 3 || !"GET".equals(reqLine[0]) || !"/v1/discovery".equals(reqLine[1])) {
                writeHttpError(out, 403, "not_authorized");
                socket.close();
                return;
            }

            Map<String, String> headers = new LinkedHashMap<>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon <= 0) {
                    writeHttpError(out, 400, "invalid_message");
                    socket.close();
                    return;
                }
                String name = lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT);
                String val = lines[i].substring(colon + 1).trim();
                if (!ALLOWED_HEADERS.contains(name)) {
                    writeHttpError(out, 400, "invalid_message");
                    socket.close();
                    return;
                }
                headers.put(name, val);
            }

            String authHeader = headers.get("x-questdb-authority");
            if (!authorityId.equals(authHeader)) {
                writeHttpError(out, 400, "authority_mismatch");
                socket.close();
                return;
            }

            String provenSan = provenSan(leaf, headers.get("x-questdb-identity"));
            if (provenSan == null) {
                writeHttpError(out, 403, "not_authorized");
                socket.close();
                return;
            }
            lastObservedIdentity = provenSan;

            if (revokedSans.contains(provenSan) || !allowedSans.contains(provenSan)) {
                writeHttpError(out, 403, "not_authorized");
                socket.close();
                return;
            }

            if (!acquire(sessionsByIdentity, provenSan, maxSessionsPerIdentity)) {
                refusedSessionCount.incrementAndGet();
                writeHttpError(out, 429, "capacity_exhausted");
                socket.close();
                return;
            }
            sessionIdentity = provenSan;

            String secKey = headers.get("sec-websocket-key");
            if (secKey == null) {
                writeHttpError(out, 400, "invalid_message");
                socket.close();
                return;
            }
            String accept = computeAccept(secKey);
            // The coordinator does not send X-QuestDB-Authority on its 101.
            String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n"
                    + "Cache-Control: no-store\r\n\r\n";
            out.write(resp.getBytes(StandardCharsets.US_ASCII));
            out.flush();

            String msgText = readMaskedClientTextFrame(in, out);
            if (msgText == null) {
                socket.close();
                return;
            }
            Map<String, Object> env = StrictMc1Json.parseObject(
                    msgText.getBytes(StandardCharsets.UTF_8), StrictMc1Json.MAX_WIRE_JSON_BYTES);
            String reqId = StrictMc1Json.requireString(env, "request_id", "Envelope");
            Map<String, Object> payload = StrictMc1Json.requireObject(env, "payload", "Envelope");

            if (payload.containsKey("resume_after")) {
                if (!acquire(watchesByIdentity, provenSan, maxWatchesPerIdentity)) {
                    refusedWatchCount.incrementAndGet();
                    sendServerFrame(out, 0x1, encodeErrorReply(reqId, "capacity_exhausted").getBytes(StandardCharsets.UTF_8));
                    sendClose(out, 1008);
                    socket.close();
                    return;
                }
                try {
                    handleWatch(socket, in, out, provenSan, reqId);
                } finally {
                    watchesByIdentity.get(provenSan).decrementAndGet();
                }
            } else {
                lookupCount.incrementAndGet();
                String reply = encodeLookupReply(reqId);
                sendServerFrame(out, 0x1, reply.getBytes(StandardCharsets.UTF_8));
                socket.setSoTimeout(500);
                try {
                    readMaskedClientTextFrame(in, out);
                } catch (IOException ignored) {
                }
                socket.close();
            }
        } catch (Exception ignored) {
            try {
                socket.close();
            } catch (IOException ignored2) {
            }
        } finally {
            if (sessionIdentity != null) {
                sessionsByIdentity.get(sessionIdentity).decrementAndGet();
            }
        }
    }

    private void handleWatch(SSLSocket socket, InputStream in, OutputStream out, String provenSan, String reqId) throws IOException {
        WatchSession session = new WatchSession(socket, out, provenSan);
        try {
            synchronized (session) {
                if (!running.get() || revokedSans.contains(provenSan)) {
                    return;
                }
                activeWatches.add(session);
                DiscoveryState snap = discoveryState;
                if (snap.quorumUnavailable || snap.state == null || snap.cursor == null) {
                    session.closed.set(true);
                    String unavail = encodeUnavailableReply(reqId, "authority_unavailable");
                    sendServerFrame(out, 0x1, unavail.getBytes(StandardCharsets.UTF_8));
                    sendClose(out, 1000);
                    return;
                }
                String snapJson = encodeSnapshotFrame(reqId, snap.cursor, snap.state);
                sendServerFrame(out, 0x1, snapJson.getBytes(StandardCharsets.UTF_8));
                if (!running.get()) {
                    session.closed.set(true);
                    return;
                }
                if (revokedSans.contains(provenSan)) {
                    session.closeWithCode(1008);
                    return;
                }
                if (discoveryState.quorumUnavailable) {
                    session.sendResnapshotAndClose("authority_unavailable");
                    return;
                }
                session.snapshotSent = true;
            }
            socket.setSoTimeout(200);
            while (running.get() && !session.closed.get()) {
                try {
                    int b0 = in.read();
                    if (b0 < 0) {
                        break;
                    }
                    int b1 = in.read();
                    if (b1 < 0) {
                        break;
                    }
                    int opcode = b0 & 0x0F;
                    boolean masked = (b1 & 0x80) != 0;
                    int len = b1 & 0x7F;
                    if (len == 126) {
                        len = ((in.read() & 0xFF) << 8) | (in.read() & 0xFF);
                    }
                    byte[] mask = masked ? readExact(in, 4) : null;
                    byte[] body = readExact(in, len);
                    if (mask != null) {
                        for (int i = 0; i < body.length; i++) {
                            body[i] = (byte) (body[i] ^ mask[i & 3]);
                        }
                    }
                    if (opcode == 0x8) {
                        break;
                    }
                    if (opcode == 0x9) {
                        session.sendRawFrame(0xA, body);
                    }
                } catch (SocketTimeoutException ignored) {
                    // keep watching
                }
            }
        } finally {
            activeWatches.remove(session);
            session.closeQuietly();
        }
    }

    private static final class DiscoveryState {
        final ManagedCursor cursor;
        final boolean quorumUnavailable;
        final LookupResult state;

        DiscoveryState(boolean quorumUnavailable, ManagedCursor cursor, LookupResult state) {
            this.quorumUnavailable = quorumUnavailable;
            this.cursor = cursor;
            this.state = state;
        }
    }

    private static final class WatchSession {
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final OutputStream out;
        private final String provenSan;
        private final SSLSocket socket;
        private volatile boolean snapshotSent;

        WatchSession(SSLSocket socket, OutputStream out, String provenSan) {
            this.socket = socket;
            this.out = out;
            this.provenSan = provenSan;
        }

        synchronized void closeQuietly() {
            closed.set(true);
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }

        synchronized void closeWithCode(int code) {
            if (closed.compareAndSet(false, true)) {
                try {
                    sendClose(out, code);
                } catch (IOException ignored) {
                }
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }

        synchronized void sendEvent(String streamId, ManagedCursor prev, ManagedCursor cur, LookupResult state) {
            if (closed.get()) {
                return;
            }
            Map<String, Object> frame = new LinkedHashMap<>();
            frame.put("kind", "event");
            frame.put("stream_id", streamId);
            frame.put("previous_cursor", prev.toJsonMap());
            frame.put("cursor", cur.toJsonMap());
            frame.put("payload", encodeProjection(state));
            try {
                sendServerFrame(out, 0x1, StrictMc1Json.encodeCanonical(frame).getBytes(StandardCharsets.UTF_8));
            } catch (IOException e) {
                closeQuietly();
            }
        }

        synchronized void sendPing(byte[] payload) {
            if (closed.get()) {
                return;
            }
            try {
                sendServerFrame(out, 0x9, payload);
            } catch (IOException e) {
                closeQuietly();
            }
        }

        synchronized void sendRawFrame(int opcode, byte[] payload) {
            if (closed.get()) {
                return;
            }
            try {
                sendServerFrame(out, opcode, payload);
            } catch (IOException e) {
                closeQuietly();
            }
        }

        synchronized void sendResnapshotAndClose(String reason) {
            if (closed.compareAndSet(false, true)) {
                Map<String, Object> frame = new LinkedHashMap<>();
                frame.put("kind", "resnapshot_required");
                frame.put("reason", reason);
                try {
                    sendServerFrame(out, 0x1, StrictMc1Json.encodeCanonical(frame).getBytes(StandardCharsets.UTF_8));
                    sendClose(out, 1000);
                } catch (IOException ignored) {
                }
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
        }
    }
}
