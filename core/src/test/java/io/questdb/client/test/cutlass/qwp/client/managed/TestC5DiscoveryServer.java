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

import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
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
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Real TLS 1.3 {@code C5}-wire-faithful {@code WSS /v1/discovery} test server supporting BOTH:
 * <ul>
 *   <li>One-way TLS 1.3 ({@code discovery.auth=open}, default in Wave T) — no client cert required,
 *       optional {@code X-QuestDB-Authority}, per-IP limits, rejects {@code Authorization} headers.</li>
 *   <li>Mutual TLS 1.3 ({@code discovery.auth=mtls}) — client cert SAN verification + allowlist/revocation.</li>
 * </ul>
 * Emits unified Wave-T {@code { primary, servers }} topology frames with per-response CSPRNG
 * replica shuffling matching {@code DiscoveryTopology::shuffle_egress_view}.
 */
public final class TestC5DiscoveryServer implements Closeable {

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

    private final Set<Thread> activeHookThreads = ConcurrentHashMap.newKeySet();
    private final List<WatchSession> activeWatches = new CopyOnWriteArrayList<>();
    private final Set<String> allowedSans = Collections.synchronizedSet(new HashSet<>());
    private final String authorityId;
    // Lock ordering: eventBroadcastLock -> WatchSession (at most one) -> stateLock -> allowedSans.
    // lifecycleLock is an independent leaf lock guarding running/openSockets/worker-start transitions
    // (never nested with stateLock or WatchSession), so acceptLoop() is never stalled while a hook holds stateLock.
    // Emergency close() interrupts active hook threads, joins acceptThread, snapshots activeWatches/openSockets,
    // and closes plain TCP rawSockets outside eventBroadcastLock, WatchSession, and JSSE locks.
    private final Object eventBroadcastLock = new Object();
    private final Object lifecycleLock = new Object();
    private final AtomicInteger lookupCount = new AtomicInteger();
    private final Set<Socket> openSockets = new HashSet<>();
    private volatile Runnable acceptLoopExitHook;
    private volatile boolean skipAuthorityValidation;
    private volatile WatchSessionHook beforeWatchRegisterHook;
    private volatile WatchSessionHook afterWatchRegisterHook;
    private volatile WatchSessionHook afterWatchSnapshotSendHook;
    private volatile Runnable onLookupHook;
    private final AtomicInteger refusedSessionCount = new AtomicInteger();
    private final AtomicInteger refusedWatchCount = new AtomicInteger();
    private final boolean requireMtls;
    private final Set<String> revokedSans = new HashSet<>();
    private final SecureRandom rng = new SecureRandom();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final ServerSocket serverSocket;
    private final Map<String, AtomicInteger> sessionsByPrincipal = new ConcurrentHashMap<>();
    private final SSLContext sslContext;
    private final Object stateLock = new Object();
    private final boolean wantClientAuth;
    private final Map<String, AtomicInteger> watchesByPrincipal = new ConcurrentHashMap<>();
    private final Thread acceptThread;

    private volatile DiscoveryState discoveryState = new DiscoveryState(false, null, null);
    private volatile String expectedCluster;
    private volatile boolean lastClientPlannedUpgradeCap;
    private volatile String lastObservedIdentity;
    private volatile String lastUpgradeRequestTarget;
    private volatile Map<String, String> lastUpgradeHeaders;
    private volatile int maxSessionsPerIdentity = Integer.MAX_VALUE;
    private volatile int maxWatchesPerIdentity = Integer.MAX_VALUE;
    private volatile boolean rejectQueryParams;
    private volatile boolean shuffleReplicas = true;
    private volatile String streamId = "c5-stream-1";

    /**
     * Constructs an mTLS-enforcing test C5 discovery server (discovery.auth=mtls).
     */
    public TestC5DiscoveryServer(
            CertAndKey serverCert,
            CertAndKey clientCa,
            String authorityId,
            String... allowedSanList
    ) throws Exception {
        this(serverCert, clientCa, true, authorityId, allowedSanList);
    }

    /**
     * Constructs a one-way TLS 1.3 (open mode) or mTLS test C5 discovery server.
     */
    public TestC5DiscoveryServer(
            CertAndKey serverCert,
            CertAndKey clientCa,
            boolean requireMtls,
            String authorityId,
            String... allowedSanList
    ) throws Exception {
        this.authorityId = authorityId;
        this.requireMtls = requireMtls;
        this.wantClientAuth = !requireMtls && clientCa != null;
        if (allowedSanList != null) {
            this.allowedSans.addAll(Arrays.asList(allowedSanList));
        }

        this.sslContext = buildServerSslContext(serverCert, clientCa);
        // Pin explicitly to IPv4 loopback (127.0.0.1) so discovery connect strings targeting 127.0.0.1
        // always reach this listener even under -Djava.net.preferIPv6Addresses=true.
        // Accept plain TCP sockets and wrap each into an SSLSocket in handleClient() so emergency
        // close() can close rawSocket without deadlocking on JSSE's SSLSocketOutputRecord lock.
        ServerSocket ss = new ServerSocket(0, 50, TestPorts.ipv4Loopback());
        try {
            ss.setSoTimeout(100);
            this.serverSocket = ss;
            this.acceptThread = new Thread(this::acceptLoop, "test-c5-discovery-accept");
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

    public int activeWatchCount() {
        assertNotInWatchHook("activeWatchCount");
        int count = 0;
        for (WatchSession w : activeWatches) {
            if (w.isActive()) {
                count++;
            }
        }
        return count;
    }

    @Override
    public void close() {
        assertNotInWatchHook("close");
        synchronized (lifecycleLock) {
            running.set(false);
        }
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        for (Thread t : activeHookThreads) {
            t.interrupt();
        }
        // Join acceptThread first so no new sockets or workers can be started after this point.
        TestWebSocketServer.joinUninterruptibly(acceptThread, 5_000L);
        Iterator<WatchSession> toClose;
        synchronized (stateLock) {
            toClose = activeWatches.iterator();
            activeWatches.clear();
        }
        while (toClose.hasNext()) {
            toClose.next().abortQuietly();
        }
        // Also close any pre-watch (mid-handshake / HTTP upgrade / lookup) sockets without
        // acquiring WatchSession monitors or JSSE locks so Case 3b non-blocking teardown stays intact.
        List<Socket> socketsToClose;
        synchronized (lifecycleLock) {
            socketsToClose = new ArrayList<>(openSockets);
        }
        for (Socket sock : socketsToClose) {
            closeQuietly(sock);
        }
    }

    public InetAddress getBindAddress() {
        return serverSocket.getInetAddress();
    }

    public int getPort() {
        return serverSocket.getLocalPort();
    }

    boolean isAcceptThreadAlive() {
        return acceptThread.isAlive();
    }

    int openSocketCount() {
        synchronized (lifecycleLock) {
            return openSockets.size();
        }
    }

    void setAcceptLoopExitHook(Runnable hook) {
        this.acceptLoopExitHook = hook;
    }

    public boolean lastClientPlannedUpgradeCap() {
        return lastClientPlannedUpgradeCap;
    }

    public String lastObservedIdentity() {
        return lastObservedIdentity;
    }

    public String lastUpgradeRequestTarget() {
        return lastUpgradeRequestTarget;
    }

    public Map<String, String> lastUpgradeHeaders() {
        return lastUpgradeHeaders;
    }

    public void setRejectQueryParams(boolean reject) {
        this.rejectQueryParams = reject;
    }

    public int lookupCount() {
        return lookupCount.get();
    }

    public int refusedSessionCount() {
        return refusedSessionCount.get();
    }

    public int refusedWatchCount() {
        return refusedWatchCount.get();
    }

    /**
     * Revokes an mTLS client SAN identity, closing any active watch sessions for that SAN with
     * WebSocket {@code Close(1008)} and rejecting subsequent upgrades and watches for it.
     *
     * <p>Only supported on mTLS-enforcing servers ({@code requireMtls == true}); open-mode servers
     * authenticate by peer IP rather than client certificate SAN and ignore {@code revokedSans}.
     *
     * @throws IllegalStateException if invoked from a watch hook or on an open-mode server
     * @throws NullPointerException  if {@code san} is {@code null}
     */
    public void revokeIdentity(String san) {
        assertNotInWatchHook("revokeIdentity");
        if (!requireMtls) {
            throw new IllegalStateException(
                    "revokeIdentity() is only supported when requireMtls is enabled"
            );
        }
        Objects.requireNonNull(san, "san");
        synchronized (eventBroadcastLock) {
            Iterator<WatchSession> targets;
            synchronized (stateLock) {
                revokedSans.add(san);
                targets = activeWatches.iterator();
            }
            while (targets.hasNext()) {
                WatchSession w = targets.next();
                if (san.equals(w.principal)) {
                    w.closeWithCode(1008);
                }
            }
        }
    }

    public void sendPingToAllWatches(byte[] payload) {
        assertNotInWatchHook("sendPingToAllWatches");
        for (WatchSession w : activeWatches) {
            w.sendPing(payload);
        }
    }

    void sendRawFrameToAllWatches(int opcode, byte[] payload) {
        assertNotInWatchHook("sendRawFrameToAllWatches");
        for (WatchSession w : activeWatches) {
            w.sendRawFrame(opcode, payload);
        }
    }

    public void sendResnapshotToAllWatches(String reason) {
        assertNotInWatchHook("sendResnapshotToAllWatches");
        for (WatchSession w : activeWatches) {
            w.sendResnapshotAndClose(reason);
        }
    }

    public void setExpectedCluster(String cluster) {
        this.expectedCluster = cluster;
    }

    public void setLimitsPerIdentity(int maxSessions, int maxWatches) {
        maxSessionsPerIdentity = maxSessions;
        maxWatchesPerIdentity = maxWatches;
    }

    public void setQuorumUnavailable(boolean unavailable) {
        assertNotInWatchHook("setQuorumUnavailable");
        synchronized (eventBroadcastLock) {
            Iterator<WatchSession> targets = null;
            synchronized (stateLock) {
                DiscoveryState cur = discoveryState;
                discoveryState = new DiscoveryState(unavailable, cur.cursor, cur.state);
                if (unavailable) {
                    targets = activeWatches.iterator();
                }
            }
            if (targets != null) {
                while (targets.hasNext()) {
                    targets.next().sendResnapshotAndClose("authority_unavailable");
                }
            }
        }
    }

    public void setShuffleReplicas(boolean shuffle) {
        this.shuffleReplicas = shuffle;
    }

    public void setState(ManagedCursor cursor, LookupResult state) {
        assertNotInWatchHook("setState");
        synchronized (eventBroadcastLock) {
            ManagedCursor prev = null;
            DiscoveryState next;
            Iterator<WatchSession> eventTargets = null;
            Iterator<WatchSession> resnapshotTargets = null;
            synchronized (stateLock) {
                DiscoveryState cur = discoveryState;
                next = new DiscoveryState(cur.quorumUnavailable, cursor, state);
                discoveryState = next;
                if (next.isPublishable()) {
                    if (cur.isPublishable()) {
                        prev = cur.cursor;
                        eventTargets = activeWatches.iterator();
                    }
                } else if (!activeWatches.isEmpty()) {
                    resnapshotTargets = activeWatches.iterator();
                }
            }
            if (eventTargets != null) {
                DiscoverySnapshot snapshot = state.snapshot();
                while (eventTargets.hasNext()) {
                    WatchSession target = eventTargets.next();
                    target.sendEvent(streamId, prev, cursor, projectForCaps(shuffleForEgress(snapshot), target.plannedUpgradeCap));
                }
            } else if (resnapshotTargets != null) {
                String reason = next.unavailableReason();
                while (resnapshotTargets.hasNext()) {
                    resnapshotTargets.next().sendResnapshotAndClose(reason);
                }
            }
        }
    }

    public void setStateWithoutWatchBroadcast(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        assertNotInWatchHook("setStateWithoutWatchBroadcast");
        synchronized (eventBroadcastLock) {
            synchronized (stateLock) {
                DiscoveryState cur = discoveryState;
                discoveryState = new DiscoveryState(
                        cur.quorumUnavailable,
                        cursor,
                        LookupResult.ok(snapshot, cursor)
                );
            }
        }
    }

    public void setSkipAuthorityValidation(boolean skip) {
        this.skipAuthorityValidation = skip;
    }

    public void setOnLookupHook(Runnable hook) {
        this.onLookupHook = hook;
    }

    /**
     * Installs a hook invoked inside {@code handleWatch()}'s {@code synchronized (session)} block
     * immediately after writing and flushing the initial snapshot frame and before post-send checks
     * and {@code snapshotSent = true}.
     *
     * <p><strong>Monitor-held contract:</strong> the hook executes while holding the attaching
     * {@code WatchSession}'s monitor. Do NOT call server methods that iterate {@code activeWatches}
     * or acquire {@code eventBroadcastLock} ({@link #activeWatchCount()}, {@link #setState},
     * {@link #setQuorumUnavailable(boolean)}, {@link #revokeIdentity(String)},
     * {@link #sendPingToAllWatches(byte[])}, {@link #sendRawFrameToAllWatches(int, byte[])},
     * {@link #sendResnapshotToAllWatches(String)}, or {@link #close()}) from inside the hook;
     * doing so fails fast with {@link IllegalStateException} to prevent multi-watch AB-BA
     * deadlocks. Query the passed {@link WatchSessionProbe} for single-session state and dispatch
     * server-wide calls from another thread. Any blocking wait inside the hook should remain
     * interruptible and be released before {@link #close()}; {@link #close()} interrupts active
     * hook threads and closes sessions without waiting on session monitors.
     */
    void setAfterWatchSnapshotSendHook(WatchSessionHook hook) {
        this.afterWatchSnapshotSendHook = hook;
    }

    /**
     * Installs a hook invoked inside {@code handleWatch()}'s {@code synchronized (session)} and
     * {@code synchronized (stateLock)} blocks after confirming the session is neither revoked nor
     * unavailable and immediately before registering the session in {@code activeWatches}.
     *
     * <p>Subject to the same monitor-held contract and {@link IllegalStateException} re-entrancy
     * guard as {@link #setAfterWatchSnapshotSendHook(WatchSessionHook)}. Because this hook holds
     * {@code stateLock}, any blocking wait inside it MUST remain interruptible so {@link #close()}
     * can interrupt it before acquiring {@code stateLock}.
     */
    void setBeforeWatchRegisterHook(WatchSessionHook hook) {
        this.beforeWatchRegisterHook = hook;
    }

    /**
     * Installs a hook invoked inside {@code handleWatch()}'s {@code synchronized (session)} and
     * {@code synchronized (stateLock)} blocks immediately after registering the session in
     * {@code activeWatches} and before reading {@code discoveryState} for the initial snapshot.
     *
     * <p>Subject to the same monitor-held contract and {@link IllegalStateException} re-entrancy
     * guard as {@link #setAfterWatchSnapshotSendHook(WatchSessionHook)}. Because this hook holds
     * {@code stateLock}, any blocking wait inside it MUST remain interruptible so {@link #close()}
     * can interrupt it before acquiring {@code stateLock}.
     */
    void setAfterWatchRegisterHook(WatchSessionHook hook) {
        this.afterWatchRegisterHook = hook;
    }

    public void setState(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        setState(cursor, LookupResult.ok(snapshot, cursor));
    }

    static SSLContext buildServerSslContext(CertAndKey serverCert, CertAndKey clientCa) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("server", serverCert.privateKey, new char[0], new Certificate[]{serverCert.cert});
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, new char[0]);

        javax.net.ssl.TrustManager[] trustManagers = null;
        if (clientCa != null) {
            KeyStore ts = KeyStore.getInstance("PKCS12");
            ts.load(null, null);
            ts.setCertificateEntry("client-ca", clientCa.cert);
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ts);
            trustManagers = tmf.getTrustManagers();
        }

        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(kmf.getKeyManagers(), trustManagers, new SecureRandom());
        return ctx;
    }

    private static boolean acquire(Map<String, AtomicInteger> openByPrincipal, String principal, int max) {
        AtomicInteger open = openByPrincipal.computeIfAbsent(principal, k -> new AtomicInteger());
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

    private static String encodeSnapshotFrame(String reqId, ManagedCursor cursor, DiscoverySnapshot snapshot) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("kind", "snapshot");
        m.put("cursor", cursor.toJsonMap());
        m.put("projection", snapshot.toJsonMap());
        return StrictMc1Json.encodeCanonical(m);
    }

    private static String encodeUnavailableReply(String reqId, String reason) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("outcome", "unavailable");
        m.put("cursor", null);
        m.put("projection", null);
        m.put("reason", reason);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static String encodeRefusedReply(String reqId, String reason) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("outcome", "refused");
        m.put("cursor", null);
        m.put("projection", null);
        m.put("reason", reason);
        return StrictMc1Json.encodeCanonical(m);
    }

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

    // Callers sharing an OutputStream across threads must serialize writes externally
    // (WatchSession synchronizes on its own monitor; lookup/pre-watch writes are single-threaded).
    static void sendServerFrame(OutputStream out, int opcode, byte[] payload) throws IOException {
        int len = payload.length;
        int headerLen = len <= 125 ? 2 : (len <= 65535 ? 4 : 10);
        byte[] frame = new byte[headerLen + len];
        frame[0] = (byte) (0x80 | (opcode & 0x0F));
        if (len <= 125) {
            frame[1] = (byte) len;
        } else if (len <= 65535) {
            frame[1] = 126;
            frame[2] = (byte) ((len >>> 8) & 0xFF);
            frame[3] = (byte) (len & 0xFF);
        } else {
            frame[1] = 127;
            for (int i = 0; i < 8; i++) {
                frame[2 + i] = (byte) (((long) len >>> ((7 - i) * 8)) & 0xFFL);
            }
        }
        System.arraycopy(payload, 0, frame, headerLen, len);
        out.write(frame);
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

    private static void closeTlsSocketPromptly(SSLSocket socket, Socket rawSocket) {
        if (socket != null) {
            try {
                // Bound JSSE's post-close_notify inbound wait (JDK 11+ SSLSocketImpl.close()
                // waits up to SO_TIMEOUT for peer close_notify, which would otherwise stall
                // server-initiated closes for up to 5s in handleClient() or 200ms in handleWatch()).
                socket.setSoTimeout(1);
            } catch (IOException ignored) {
            }
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
        closeQuietly(rawSocket);
    }

    private static void closeQuietly(Socket socket) {
        if (socket == null) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private void acceptLoop() {
        try {
            while (running.get()) {
                try {
                    Socket rawClient = serverSocket.accept();
                    Thread worker = new Thread(() -> handleClient(rawClient), "test-c5-discovery-conn");
                    worker.setDaemon(true);
                    boolean started;
                    synchronized (lifecycleLock) {
                        started = running.get();
                        if (started) {
                            openSockets.add(rawClient);
                            worker.start();
                        }
                    }
                    if (!started) {
                        closeQuietly(rawClient);
                        break;
                    }
                } catch (SocketTimeoutException ignored) {
                    // check running
                } catch (IOException ignored) {
                }
            }
        } finally {
            Runnable hook = acceptLoopExitHook;
            if (hook != null) {
                hook.run();
            }
        }
    }

    private boolean isRevoked(String san) {
        synchronized (stateLock) {
            return revokedSans.contains(san);
        }
    }

    private String encodeLookupReply(String reqId, boolean plannedUpgradeCap) {
        DiscoveryState snap = discoveryState;
        if (!snap.isPublishable()) {
            return snap.encodeNonPublishableReply(reqId);
        }
        DiscoverySnapshot shuffled = projectForCaps(shuffleForEgress(snap.state.snapshot()), plannedUpgradeCap);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format", StrictMc1Json.FORMAT_MC1);
        m.put("request_id", reqId);
        m.put("outcome", "ok");
        m.put("cursor", snap.cursor.toJsonMap());
        m.put("projection", shuffled.toJsonMap());
        m.put("reason", "none");
        return StrictMc1Json.encodeCanonical(m);
    }

    private void handleClient(Socket rawSocket) {
        String sessionPrincipal = null;
        SSLSocket socket = null;
        try {
            rawSocket.setSoTimeout(5_000);
            socket = (SSLSocket) sslContext.getSocketFactory().createSocket(
                    rawSocket,
                    rawSocket.getInetAddress().getHostAddress(),
                    rawSocket.getPort(),
                    true
            );
            socket.setUseClientMode(false);
            socket.setEnabledProtocols(new String[]{"TLSv1.3"});
            if (requireMtls) {
                socket.setNeedClientAuth(true);
            } else if (wantClientAuth) {
                socket.setWantClientAuth(true);
            }
            socket.setSoTimeout(5_000);
            socket.startHandshake();

            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 8192);
            OutputStream out = socket.getOutputStream();

            byte[] headerBytes = readHttpHeaders(in);
            String req = new String(headerBytes, StandardCharsets.US_ASCII);
            String[] lines = req.substring(0, req.length() - 4).split("\r\n", -1);
            String[] reqLine = lines[0].split(" ");
            if (reqLine.length < 3 || !"GET".equals(reqLine[0])) {
                writeHttpError(out, 403, "not_authorized");
                return;
            }
            String requestTarget = reqLine[1];
            lastUpgradeRequestTarget = requestTarget;
            lastClientPlannedUpgradeCap = false;
            int queryIdx = requestTarget.indexOf('?');
            String requestPath = queryIdx < 0 ? requestTarget : requestTarget.substring(0, queryIdx);
            if (!"/v1/discovery".equals(requestPath)) {
                writeHttpError(out, 403, "not_authorized");
                return;
            }
            boolean plannedUpgradeCap = false;
            if (queryIdx >= 0) {
                if (rejectQueryParams) {
                    writeHttpError(out, 400, "invalid_message");
                    return;
                }
                String rawQuery = requestTarget.substring(queryIdx + 1);
                if (!("caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE).equals(rawQuery)) {
                    writeHttpError(out, 400, "invalid_message");
                    return;
                }
                plannedUpgradeCap = true;
            }
            lastClientPlannedUpgradeCap = plannedUpgradeCap;

            Map<String, String> headers = new LinkedHashMap<>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon <= 0) {
                    writeHttpError(out, 400, "invalid_message");
                    return;
                }
                String name = lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT);
                String val = lines[i].substring(colon + 1).trim();
                if (!ALLOWED_HEADERS.contains(name)) {
                    writeHttpError(out, 400, "invalid_message");
                    return;
                }
                headers.put(name, val);
            }
            lastUpgradeHeaders = Collections.unmodifiableMap(new LinkedHashMap<>(headers));

            String authHeader = headers.get("x-questdb-authority");
            if (!skipAuthorityValidation && authHeader != null && !authorityId.equals(authHeader)) {
                writeHttpError(out, 409, "authority_mismatch");
                return;
            }

            String principal;
            if (requireMtls) {
                Certificate[] peerCerts = socket.getSession().getPeerCertificates();
                X509Certificate leaf = (X509Certificate) peerCerts[0];
                String provenSan = provenSan(leaf, headers.get("x-questdb-identity"));
                if (provenSan == null) {
                    writeHttpError(out, 403, "not_authorized");
                    return;
                }
                lastObservedIdentity = provenSan;
                if (isRevoked(provenSan) || !allowedSans.contains(provenSan)) {
                    writeHttpError(out, 403, "not_authorized");
                    return;
                }
                principal = provenSan;
            } else {
                // One-way TLS (open) mode: peer IP principal.
                principal = socket.getInetAddress().getHostAddress();
                lastObservedIdentity = null;
            }

            if (!acquire(sessionsByPrincipal, principal, maxSessionsPerIdentity)) {
                refusedSessionCount.incrementAndGet();
                writeHttpError(out, 429, "capacity_exhausted");
                return;
            }
            sessionPrincipal = principal;

            String secKey = headers.get("sec-websocket-key");
            if (secKey == null) {
                writeHttpError(out, 400, "invalid_message");
                return;
            }
            String accept = computeAccept(secKey);
            String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n"
                    + "Cache-Control: no-store\r\n\r\n";
            out.write(resp.getBytes(StandardCharsets.US_ASCII));
            out.flush();

            String msgText = readMaskedClientTextFrame(in, out);
            if (msgText == null) {
                return;
            }
            Map<String, Object> env = StrictMc1Json.parseObject(
                    msgText.getBytes(StandardCharsets.UTF_8), StrictMc1Json.MAX_WIRE_JSON_BYTES);
            String reqId = StrictMc1Json.requireString(env, "request_id", "Envelope");
            Map<String, Object> payload = StrictMc1Json.requireObject(env, "payload", "Envelope");

            // Validate optional authority_id / cluster pins if provided in the Wave-T request payload.
            Object reqAuth = payload.get("authority_id");
            if (!skipAuthorityValidation && reqAuth instanceof String && !authorityId.equals(reqAuth)) {
                sendServerFrame(out, 0x1, encodeRefusedReply(reqId, "authority_mismatch").getBytes(StandardCharsets.UTF_8));
                return;
            }
            Object reqCluster = payload.get("cluster");
            if (expectedCluster != null && reqCluster instanceof String && !expectedCluster.equals(reqCluster)) {
                sendServerFrame(out, 0x1, encodeRefusedReply(reqId, "not_authorized").getBytes(StandardCharsets.UTF_8));
                return;
            }

            if (payload.containsKey("resume_after")) {
                StrictMc1Json.requireExactKeys(
                        payload, "TopologyWatchSubscribePayload",
                        "authority_id", "cluster", "database_id", "resume_after", "storage_namespace"
                );
                if (!acquire(watchesByPrincipal, principal, maxWatchesPerIdentity)) {
                    refusedWatchCount.incrementAndGet();
                    sendServerFrame(out, 0x1, encodeErrorReply(reqId, "capacity_exhausted").getBytes(StandardCharsets.UTF_8));
                    sendClose(out, 1008);
                    return;
                }
                final AtomicBoolean watchSlotReleased = new AtomicBoolean(false);
                final Runnable releaseWatchSlot = () -> {
                    if (watchSlotReleased.compareAndSet(false, true)) {
                        watchesByPrincipal.get(principal).decrementAndGet();
                    }
                };
                try {
                    handleWatch(rawSocket, socket, in, out, principal, reqId, plannedUpgradeCap, releaseWatchSlot);
                } finally {
                    releaseWatchSlot.run();
                }
            } else {
                StrictMc1Json.requireExactKeys(
                        payload, "TopologyLookupRequestPayload",
                        "authority_id", "cluster", "database_id", "storage_namespace"
                );
                lookupCount.incrementAndGet();
                Runnable hook = this.onLookupHook;
                if (hook != null) {
                    hook.run();
                }
                String reply = encodeLookupReply(reqId, plannedUpgradeCap);
                sendServerFrame(out, 0x1, reply.getBytes(StandardCharsets.UTF_8));
                socket.setSoTimeout(500);
                try {
                    readMaskedClientTextFrame(in, out);
                } catch (IOException ignored) {
                }
            }
        } catch (Exception ignored) {
            // Socket is closed promptly in finally.
        } finally {
            if (sessionPrincipal != null) {
                sessionsByPrincipal.get(sessionPrincipal).decrementAndGet();
            }
            try {
                closeTlsSocketPromptly(socket, rawSocket);
            } finally {
                synchronized (lifecycleLock) {
                    openSockets.remove(rawSocket);
                }
            }
        }
    }

    private void assertNotInWatchHook(String method) {
        if (activeHookThreads.contains(Thread.currentThread())) {
            throw new IllegalStateException(
                    method + "() must not be called from a TestC5DiscoveryServer watch hook while holding a WatchSession monitor"
            );
        }
    }

    private void runWatchHook(WatchSessionHook hook, WatchSession session) {
        if (hook == null) {
            return;
        }
        Thread current = Thread.currentThread();
        activeHookThreads.add(current);
        try {
            if (!running.get()) {
                return;
            }
            hook.onWatchSession(session);
        } finally {
            activeHookThreads.remove(current);
        }
    }

    private void handleWatch(
            Socket rawSocket,
            SSLSocket socket,
            InputStream in,
            OutputStream out,
            String principal,
            String reqId,
            boolean plannedUpgradeCap,
            Runnable releaseWatchSlot
    ) throws IOException {
        WatchSession session = new WatchSession(rawSocket, socket, out, principal, plannedUpgradeCap, releaseWatchSlot);
        try {
            synchronized (session) {
                boolean established = false;
                try {
                    DiscoveryState snap = null;
                    DiscoveryState nonPublishable = null;
                    boolean revoked = false;
                    synchronized (stateLock) {
                        if (!running.get()) {
                            return;
                        }
                        if (requireMtls && revokedSans.contains(principal)) {
                            revoked = true;
                        } else {
                            DiscoveryState initial = discoveryState;
                            if (!initial.isPublishable()) {
                                nonPublishable = initial;
                            } else {
                                runWatchHook(this.beforeWatchRegisterHook, session);
                                if (!running.get()) {
                                    return;
                                }
                                activeWatches.add(session);
                                runWatchHook(this.afterWatchRegisterHook, session);
                                if (!running.get()) {
                                    activeWatches.remove(session);
                                    return;
                                }
                                snap = discoveryState;
                            }
                        }
                    }
                    if (!running.get()) {
                        return;
                    }
                    if (revoked) {
                        session.closeWithCode(1008);
                        return;
                    }
                    if (nonPublishable != null) {
                        session.releaseWatchSlot();
                        String reply = nonPublishable.encodeNonPublishableReply(reqId);
                        sendServerFrame(out, 0x1, reply.getBytes(StandardCharsets.UTF_8));
                        sendClose(out, 1000);
                        closeTlsSocketPromptly(socket, rawSocket);
                        return;
                    }
                    String snapJson = encodeSnapshotFrame(
                            reqId,
                            snap.cursor,
                            projectForCaps(shuffleForEgress(snap.state.snapshot()), plannedUpgradeCap)
                    );
                    sendServerFrame(out, 0x1, snapJson.getBytes(StandardCharsets.UTF_8));
                    runWatchHook(this.afterWatchSnapshotSendHook, session);
                    if (!running.get()) {
                        return;
                    }
                    if (requireMtls && isRevoked(principal)) {
                        session.closeWithCode(1008);
                        return;
                    }
                    DiscoveryState current = discoveryState;
                    if (!current.isPublishable()) {
                        session.sendResnapshotAndClose(current.unavailableReason());
                        return;
                    }
                    // Lower SO_TIMEOUT before releasing session's monitor so a concurrent
                    // closeTlsSocketPromptly() cannot have its 1ms bound overwritten to 200ms.
                    socket.setSoTimeout(200);
                    session.snapshotSent = true;
                    established = true;
                } finally {
                    if (!established) {
                        session.releaseWatchSlot();
                        session.closed.set(true);
                    }
                }
            }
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
            session.closeFromReader();
            activeWatches.remove(session);
        }
    }

    private static DiscoverySnapshot projectForCaps(DiscoverySnapshot snapshot, boolean plannedUpgradeCap) {
        if (!plannedUpgradeCap && snapshot.isPlannedUpgrade()) {
            return new DiscoverySnapshot(PrimaryProjection.noActive("shutdown"), snapshot.servers());
        }
        return snapshot;
    }

    private DiscoverySnapshot shuffleForEgress(DiscoverySnapshot snapshot) {
        if (!shuffleReplicas || snapshot.servers().size() <= 1) {
            return snapshot;
        }
        DiscoveryServer primary = null;
        List<DiscoveryServer> readyReplicas = new ArrayList<>();
        List<DiscoveryServer> unreadyReplicas = new ArrayList<>();
        for (DiscoveryServer s : snapshot.servers()) {
            if (s.role() == DiscoveryServerRole.PRIMARY) {
                primary = s;
            } else if (s.readReady()) {
                readyReplicas.add(s);
            } else {
                unreadyReplicas.add(s);
            }
        }
        Collections.shuffle(readyReplicas, rng);
        Collections.shuffle(unreadyReplicas, rng);
        List<DiscoveryServer> ordered = new ArrayList<>(snapshot.servers().size());
        if (primary != null) {
            ordered.add(primary);
        }
        ordered.addAll(readyReplicas);
        ordered.addAll(unreadyReplicas);
        return new DiscoverySnapshot(snapshot.primary(), ordered);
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

        String encodeNonPublishableReply(String reqId) {
            if (quorumUnavailable || state == null || state.isOk()) {
                return encodeUnavailableReply(reqId, "authority_unavailable");
            }
            String reason = unavailableReason();
            if (state.isRefused()) {
                return encodeRefusedReply(reqId, reason);
            }
            return encodeUnavailableReply(reqId, reason);
        }

        boolean isPublishable() {
            return !quorumUnavailable && cursor != null && state != null && state.isOk();
        }

        String unavailableReason() {
            if (quorumUnavailable || state == null || state.isOk()) {
                return "authority_unavailable";
            }
            String reason = state.reason();
            return (reason != null && !reason.isEmpty()) ? reason : state.errorCode();
        }
    }

    /**
     * Read-only view of the single watch session currently invoking a {@link WatchSessionHook}.
     * Safe to query from inside a hook even in multi-watch tests because it inspects only the
     * session whose monitor the calling thread already holds, without iterating {@code activeWatches}.
     */
    interface WatchSessionProbe {
        boolean isActive();

        boolean wasEstablished();
    }

    /**
     * Test hook invoked from {@link TestC5DiscoveryServer}'s watch handshake while holding the
     * attaching {@code WatchSession}'s monitor.
     */
    @FunctionalInterface
    interface WatchSessionHook {
        void onWatchSession(WatchSessionProbe session);
    }

    private static final class WatchSession implements WatchSessionProbe {
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final OutputStream out;
        private final boolean plannedUpgradeCap;
        private final String principal;
        private final Socket rawSocket;
        private final Runnable releaseWatchSlot;
        private final SSLSocket socket;
        // Guarded by this (WatchSession monitor).
        private boolean snapshotSent;

        WatchSession(
                Socket rawSocket,
                SSLSocket socket,
                OutputStream out,
                String principal,
                boolean plannedUpgradeCap,
                Runnable releaseWatchSlot
        ) {
            this.rawSocket = rawSocket;
            this.socket = socket;
            this.out = out;
            this.principal = principal;
            this.plannedUpgradeCap = plannedUpgradeCap;
            this.releaseWatchSlot = releaseWatchSlot;
        }

        @Override
        public synchronized boolean isActive() {
            return !closed.get() && snapshotSent;
        }

        @Override
        public synchronized boolean wasEstablished() {
            return snapshotSent;
        }

        void abortQuietly() {
            releaseWatchSlot();
            closed.set(true);
            try {
                rawSocket.close();
            } catch (IOException ignored) {
            }
        }

        synchronized void closeFromReader() {
            releaseWatchSlot();
            boolean firstClose = closed.compareAndSet(false, true);
            if (firstClose) {
                closeTlsSocketPromptly(socket, rawSocket);
            } else {
                closeQuietly(rawSocket);
            }
        }

        synchronized void closeWithCode(int code) {
            if (closed.get()) {
                return;
            }
            releaseWatchSlot();
            if (closed.compareAndSet(false, true)) {
                try {
                    sendClose(out, code);
                } catch (IOException ignored) {
                }
                closeTlsSocketPromptly(socket, rawSocket);
            }
        }

        void releaseWatchSlot() {
            releaseWatchSlot.run();
        }

        synchronized void sendEvent(String streamId, ManagedCursor prev, ManagedCursor cur, DiscoverySnapshot snapshot) {
            if (closed.get()) {
                return;
            }
            Map<String, Object> frame = new LinkedHashMap<>();
            frame.put("kind", "event");
            frame.put("stream_id", streamId);
            frame.put("previous_cursor", prev.toJsonMap());
            frame.put("cursor", cur.toJsonMap());
            frame.put("payload", snapshot.toJsonMap());
            try {
                sendServerFrame(out, 0x1, StrictMc1Json.encodeCanonical(frame).getBytes(StandardCharsets.UTF_8));
            } catch (IOException e) {
                abortQuietly();
            }
        }

        synchronized void sendPing(byte[] payload) {
            if (closed.get()) {
                return;
            }
            try {
                sendServerFrame(out, 0x9, payload);
            } catch (IOException e) {
                abortQuietly();
            }
        }

        synchronized void sendRawFrame(int opcode, byte[] payload) {
            if (closed.get()) {
                return;
            }
            try {
                sendServerFrame(out, opcode, payload);
            } catch (IOException e) {
                abortQuietly();
            }
        }

        synchronized void sendResnapshotAndClose(String reason) {
            if (closed.get()) {
                return;
            }
            releaseWatchSlot();
            if (closed.compareAndSet(false, true)) {
                Map<String, Object> frame = new LinkedHashMap<>();
                frame.put("kind", "resnapshot_required");
                frame.put("reason", reason);
                try {
                    sendServerFrame(out, 0x1, StrictMc1Json.encodeCanonical(frame).getBytes(StandardCharsets.UTF_8));
                    sendClose(out, 1000);
                } catch (IOException ignored) {
                }
                closeTlsSocketPromptly(socket, rawSocket);
            }
        }
    }
}
