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

package io.questdb.client.cutlass.qwp.client.managed;

import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Production mTLS RFC 6455 WebSocket discovery client speaking the {@code mc/1}
 * {@code WSS /v1/discovery} protocol directly to configured coordinator origins (C3 / C5).
 *
 * <p>Security and liveness invariants ({@code D-33}–{@code D-36}, {@code A5}):
 * <ul>
 *   <li>Connects ONLY to configured {@code wss://} coordinator endpoints with mutual TLS,
 *       explicit server SAN verification, zero HTTP 3xx redirect following, and 16 KiB HTTP
 *       header / JSON frame caps.</li>
 *   <li>With a config from a connect string, reads {@code tls_roots}, {@code tls_cert} and
 *       {@code tls_key} again before every coordinator connection, so rotated files take effect without
 *       a restart. While they are incomplete or do not belong together, it keeps the last good set.</li>
 *   <li>{@link #lookupFresh(long)} ALWAYS queries the coordinator quorum within the supplied
 *       deadline and NEVER returns a cached binding when quorum is unavailable. It asks a busy
 *       coordinator ({@code capacity_exhausted}, {@code rate_limited}) again until the deadline. It reports the refusal
 *       of one coordinator only when no other names the primary or confirms that there is none.</li>
 *   <li>{@link #watch(ManagedCursor, WatchListener)} validates snapshot/event cursor monotonicity,
 *       rejects regressions and scope mismatches, detects {@code stream_id} restarts and broken
 *       predecessor chains, handles {@code ResnapshotRequired}, and marks diagnostic staleness
 *       after {@link CoordinatorDiscoveryConfig#staleThresholdMillis()} (default 30s) without a
 *       committed discovery event (WS Ping/Pong heartbeats never refresh staleness).</li>
 * </ul>
 */
public final class CoordinatorDiscoveryClient implements ManagedDiscoveryClient {

    // RFC 6455 close code 1001 Going Away (graceful voter drain / shutdown behind an L4 LB).
    private static final int CLOSE_GOING_AWAY = 1001;
    // The watch of a connect must get past silent coordinators well before the connect times out.
    private static final long CONNECT_WATCH_ATTACH_TIMEOUT_MILLIS = 2_000L;
    private static final long GRACEFUL_RECONNECT_DWELL_NANOS = TimeUnit.MILLISECONDS.toNanos(500L);
    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorDiscoveryClient.class);
    // Stands for a code whose text is not shown.
    private static final String MALFORMED_CODE = "malformed_code";
    private static final long MAX_BUSY_BACKOFF_MILLIS = 500L;
    private static final int MAX_FRAGMENTS_PER_MESSAGE = 1_024;
    // Cap per-IP connect timeout when multiple IPs remain so one blackholed address cannot starve healthy peers.
    private static final long MAX_PER_IP_CONNECT_TIMEOUT_MILLIS = 5_000L;
    private static final int MAX_RESOLVED_IPS = 64;
    private static final int MAX_SINGLE_LB_IO_RETRIES = 3;
    private static final int MAX_SUPPRESSED_DIAL_ERRORS = 16;
    private static final long MAX_WATCH_RETRY_AFTER_MILLIS = 5_000L;
    private static final long MIN_BUSY_BACKOFF_MILLIS = 50L;
    private static final int OPCODE_BINARY = 0x2;
    private static final int OPCODE_CLOSE = 0x8;
    private static final int OPCODE_CONTINUATION = 0x0;
    private static final int OPCODE_PING = 0x9;
    private static final int OPCODE_PONG = 0xA;
    private static final int OPCODE_TEXT = 0x1;
    private static final long TLS_RELOAD_WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final long WATCH_ATTACH_TIMEOUT_MILLIS = 10_000L;
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    // The TCP sockets below TLS: closing one ends the dial and the handshake at once with every TLS provider.
    private final Set<Socket> activeLookupSockets =
            Collections.newSetFromMap(new ConcurrentHashMap<Socket, Boolean>());
    private final ConcurrentHashMap<Thread, LookupAbortHandle> activeLookupAbortsByThread =
            new ConcurrentHashMap<Thread, LookupAbortHandle>();
    private final ConcurrentHashMap<Thread, Socket> activeLookupSocketsByThread =
            new ConcurrentHashMap<Thread, Socket>();
    private final Set<LiveWatchHandle> activeWatches =
            Collections.newSetFromMap(new ConcurrentHashMap<LiveWatchHandle, Boolean>());
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CoordinatorDiscoveryConfig config;
    private final HostResolver hostResolver;
    private final LongSupplier nanoClock;
    private final SecureRandom rng = new SecureRandom();
    private final Object scopePinLock = new Object();
    private final SocketConnector socketConnector;
    private final Object tlsMaterialLock = new Object();
    private final Object watchLifecycleLock = new Object();
    private volatile ScopePins scopePins;
    private volatile CoordinatorDiscoveryConfig.TlsMaterial tlsMaterial;
    // Why the TLS files on disk are not in use, or null when they are.
    private volatile String tlsReloadFailure;
    private long tlsReloadWarnedNanos;

    public CoordinatorDiscoveryClient(CoordinatorDiscoveryConfig config) {
        this(config, System::nanoTime, InetAddress::getAllByName, Socket::connect);
    }

    /**
     * @param nanoClock replaces {@link System#nanoTime()} for connect, lookup, and watch deadlines, watch
     *                  staleness, and the limit on repeated warnings; socket timeouts stay real
     */
    @TestOnly
    public CoordinatorDiscoveryClient(CoordinatorDiscoveryConfig config, LongSupplier nanoClock) {
        this(config, nanoClock, InetAddress::getAllByName, Socket::connect);
    }

    /**
     * @param nanoClock    replaces {@link System#nanoTime()} for connect, lookup, and watch deadlines, watch
     *                     staleness, and the limit on repeated warnings; socket timeouts stay real
     * @param hostResolver replaces {@link InetAddress#getAllByName(String)} for deterministic multi-IP DNS tests
     */
    @TestOnly
    public CoordinatorDiscoveryClient(
            CoordinatorDiscoveryConfig config,
            LongSupplier nanoClock,
            HostResolver hostResolver
    ) {
        this(config, nanoClock, hostResolver, Socket::connect);
    }

    /**
     * @param nanoClock       replaces {@link System#nanoTime()} for connect, lookup, and watch deadlines, watch
     *                        staleness, and the limit on repeated warnings; socket timeouts stay real
     * @param hostResolver    replaces {@link InetAddress#getAllByName(String)} for deterministic multi-IP DNS tests
     * @param socketConnector replaces {@link Socket#connect(java.net.SocketAddress, int)} for deterministic dial tests
     */
    @TestOnly
    public CoordinatorDiscoveryClient(
            CoordinatorDiscoveryConfig config,
            LongSupplier nanoClock,
            HostResolver hostResolver,
            SocketConnector socketConnector
    ) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        if (nanoClock == null) {
            throw new IllegalArgumentException("nanoClock cannot be null");
        }
        if (hostResolver == null) {
            throw new IllegalArgumentException("hostResolver cannot be null");
        }
        if (socketConnector == null) {
            throw new IllegalArgumentException("socketConnector cannot be null");
        }
        this.config = config;
        this.nanoClock = nanoClock;
        this.hostResolver = hostResolver;
        this.socketConnector = socketConnector;
        this.tlsMaterial = config.tlsMaterial();
        this.scopePins = new ScopePins(
                config.expectedAuthorityId(),
                config.expectedCluster(),
                config.expectedStorageNamespace(),
                config.expectedDatabaseId()
        );
    }

    /**
     * DNS resolver hook for deterministic multi-IP failover tests. Production uses
     * {@link InetAddress#getAllByName(String)}.
     */
    @TestOnly
    @FunctionalInterface
    public interface HostResolver {
        InetAddress[] resolveAll(String host) throws UnknownHostException;
    }

    /**
     * TCP socket dial hook for deterministic multi-IP and connect-error tests. Production uses
     * {@link Socket#connect(java.net.SocketAddress, int)}.
     */
    @TestOnly
    @FunctionalInterface
    public interface SocketConnector {
        void connect(Socket socket, InetSocketAddress endpoint, int timeoutMillis) throws IOException;
    }

    /**
     * Constructs a live {@link CoordinatorDiscoveryClient} solely from a symmetric {@code wss::}
     * discovery connect string (parsing grammar, verifying PEM files, and extracting/validating
     * single-SAN {@code X-QuestDB-Identity} before any socket is opened).
     */
    public static CoordinatorDiscoveryClient fromConnectString(CharSequence connectString) {
        return new CoordinatorDiscoveryClient(CoordinatorDiscoveryConfig.fromConnectString(connectString));
    }

    /**
     * Constructs a live {@link CoordinatorDiscoveryClient} from a symmetric {@code wss::}
     * discovery connect string with optional pinned {@code storageNamespace} and
     * {@code expectedDatabaseId}.
     */
    public static CoordinatorDiscoveryClient fromConnectString(
            CharSequence connectString,
            String storageNamespace,
            String expectedDatabaseId
    ) {
        return new CoordinatorDiscoveryClient(
                CoordinatorDiscoveryConfig.fromConnectString(connectString, storageNamespace, expectedDatabaseId)
        );
    }

    /**
     * Aborts any in-flight {@link #lookupFresh(long)} socket currently dialed by {@code thread}
     * without closing this shared client or affecting other threads' lookups or watches.
     */
    @Override
    public void abortInFlightLookup(Thread thread) {
        if (thread == null) {
            return;
        }
        LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(thread);
        if (abortHandle != null) {
            abortHandle.abort();
        }
        Socket s = activeLookupSocketsByThread.get(thread);
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
    }

    public CoordinatorDiscoveryConfig config() {
        return config;
    }

    /**
     * Returns the configured or dynamically pinned {@code authority_id}, or {@code null} until the
     * first verified discovery response is received in unpinned one-way TLS mode.
     */
    public String pinnedAuthorityId() {
        return scopePins.authorityId;
    }

    /**
     * The identity of the client certificate loaded last; it can change when the certificate rotates.
     */
    @Override
    public String resolvedIdentity() {
        return tlsMaterial.clientIdentity;
    }

    @Override
    public void close() {
        List<LiveWatchHandle> watchesToClose;
        synchronized (watchLifecycleLock) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            watchesToClose = new ArrayList<LiveWatchHandle>(activeWatches);
            activeWatches.clear();
        }
        for (LookupAbortHandle h : activeLookupAbortsByThread.values()) {
            h.abort();
        }
        for (Socket s : activeLookupSockets) {
            try {
                s.close();
            } catch (IOException ignored) {
                // ignore
            }
        }
        activeLookupSockets.clear();
        activeLookupSocketsByThread.clear();
        for (int i = 0, n = watchesToClose.size(); i < n; i++) {
            watchesToClose.get(i).close();
        }
    }

    @Override
    public LookupResult lookupFresh(long timeoutMs) {
        if (closed.get()) {
            return LookupResult.unavailable("client_closed");
        }
        long effectiveTimeoutMs = Math.max(1L, timeoutMs);
        long deadlineNanos = nanoClock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(effectiveTimeoutMs);
        final Thread currentThread = Thread.currentThread();
        final LookupAbortHandle abortHandle = new LookupAbortHandle();
        final LookupAbortHandle previousHandle = activeLookupAbortsByThread.put(currentThread, abortHandle);
        try {
            // One attempt state per coordinator, in the listed order.
            int endpointCount = config.endpoints().size();
            EndpointAttemptState[] states = new EndpointAttemptState[endpointCount];
            for (int i = 0; i < endpointCount; i++) {
                states[i] = new EndpointAttemptState();
            }
            long backoffMs = MIN_BUSY_BACKOFF_MILLIS;
            while (true) {
                LookupResult result = askCoordinators(states, deadlineNanos, abortHandle);
                if (result != null) {
                    return result;
                }
                if (abortHandle.isAborted()) {
                    List<LookupResult> recorded = collectNonNullFailures(states);
                    return recorded.isEmpty()
                            ? LookupResult.unavailable("request_cancelled")
                            : combineFailures(recorded);
                }
                if (countToAsk(states) == 0) {
                    return combineFailures(collectAllFailures(states));
                }
                long remainingMs = remainingMillis(deadlineNanos);
                Long retryAfterHint = minRetryAfterMillis(states);
                long pauseMs = computeRetryPauseMillis(backoffMs, retryAfterHint, remainingMs);
                if (remainingMs <= pauseMs) {
                    return combineFailures(collectAllFailures(states));
                }
                if (closed.get()) {
                    return LookupResult.unavailable("client_closed");
                }
                try {
                    abortHandle.awaitPause(pauseMs);
                } catch (InterruptedException e) {
                    // askCoordinators() ends the lookup, as it does when the client was closed.
                    currentThread.interrupt();
                }
                backoffMs = Math.min(backoffMs * 2L, MAX_BUSY_BACKOFF_MILLIS);
            }
        } finally {
            if (previousHandle == null) {
                activeLookupAbortsByThread.remove(currentThread, abortHandle);
            } else {
                activeLookupAbortsByThread.put(currentThread, previousHandle);
            }
        }
    }

    @Override
    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
        return watch(afterCursor, listener, 0L);
    }

    @Override
    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener, long attachDelayMillis) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null");
        }
        if (afterCursor != null) {
            validateCursorAgainstPins(afterCursor);
        }
        LiveWatchHandle handle = new LiveWatchHandle(afterCursor, listener, attachDelayMillis);
        synchronized (watchLifecycleLock) {
            if (closed.get()) {
                throw new IllegalStateException("CoordinatorDiscoveryClient is closed");
            }
            // Throws when the thread cannot be created, and then nothing is left to close.
            handle.start();
            activeWatches.add(handle);
        }
        return handle;
    }

    public static String appendPlannedUpgradeCap(String path) {
        if (path == null || path.isEmpty()) {
            return "/v1/discovery?caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE;
        }
        int q = path.indexOf('?');
        if (q < 0) {
            return path + "?caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE;
        }
        String query = path.substring(q + 1);
        if (query.isEmpty()) {
            return path + "caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE;
        }
        String[] params = query.split("&", -1);
        int firstCapsIdx = -1;
        for (int i = 0; i < params.length; i++) {
            String param = params[i];
            if (param.startsWith("caps=")) {
                if (firstCapsIdx < 0) {
                    firstCapsIdx = i;
                }
                String rawCaps = param.substring(5);
                String[] tokens = rawCaps.split(",", -1);
                for (int t = 0; t < tokens.length; t++) {
                    if (ManagedDiscoveryClient.CAP_PLANNED_UPGRADE.equals(tokens[t])) {
                        return path;
                    }
                }
            }
        }
        if (firstCapsIdx >= 0) {
            String rawCaps = params[firstCapsIdx].substring(5);
            StringBuilder rebuilt = new StringBuilder(path.length() + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE.length() + 1);
            rebuilt.append(path, 0, q + 1);
            for (int j = 0; j < params.length; j++) {
                if (j > 0) {
                    rebuilt.append('&');
                }
                if (j == firstCapsIdx) {
                    rebuilt.append("caps=");
                    if (!rawCaps.isEmpty()) {
                        rebuilt.append(rawCaps);
                        if (!rawCaps.endsWith(",")) {
                            rebuilt.append(',');
                        }
                    }
                    rebuilt.append(ManagedDiscoveryClient.CAP_PLANNED_UPGRADE);
                } else {
                    rebuilt.append(params[j]);
                }
            }
            return rebuilt.toString();
        }
        return path.endsWith("&")
                ? path + "caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE
                : path + "&caps=" + ManagedDiscoveryClient.CAP_PLANNED_UPGRADE;
    }

    static String computeWebSocketAccept(String secKey) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            sha1.update(secKey.getBytes(StandardCharsets.US_ASCII));
            sha1.update(WS_GUID.getBytes(StandardCharsets.US_ASCII));
            return Base64.getEncoder().encodeToString(sha1.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 digest unavailable", e);
        }
    }

    static void verifyServerSan(SSLSession session, String expectedSan) throws IOException {
        Certificate[] peerCerts = session.getPeerCertificates();
        if (peerCerts == null || peerCerts.length == 0 || !(peerCerts[0] instanceof X509Certificate)) {
            throw new IOException("server did not present an X.509 certificate");
        }
        X509Certificate leaf = (X509Certificate) peerCerts[0];
        String target = stripIpBrackets(expectedSan).toLowerCase(Locale.ROOT);
        byte[] targetIp = parseIpLiteralBytes(target);
        try {
            Collection<List<?>> sans = leaf.getSubjectAlternativeNames();
            if (sans != null) {
                for (List<?> entry : sans) {
                    if (entry == null || entry.size() < 2) {
                        continue;
                    }
                    Object typeObj = entry.get(0);
                    Object valObj = entry.get(1);
                    if (!(typeObj instanceof Integer) || !(valObj instanceof String)) {
                        continue;
                    }
                    int type = ((Integer) typeObj).intValue();
                    String val = ((String) valObj).toLowerCase(Locale.ROOT);
                    // 2 = dNSName, 7 = iPAddress
                    if (type == 2 && targetIp == null && matchesSan(target, val, true)) {
                        return;
                    }
                    if (type == 7 && matchesIpSan(target, targetIp, val)) {
                        return;
                    }
                }
            }
        } catch (CertificateParsingException e) {
            throw new IOException("failed to parse server certificate SANs", e);
        }
        throw new IOException("server certificate SAN did not match expected identity '" + expectedSan + '\'');
    }

    private static String closeCodeSuffix(byte[] payload) {
        int code = extractCloseCode(payload);
        return code < 0 ? "" : " (close code " + code + ')';
    }

    private static long computeRetryPauseMillis(long backoffMs, Long retryAfterMs, long remainingMs) {
        if (retryAfterMs != null) {
            long hintMs = retryAfterMs.longValue();
            long pause;
            if (hintMs <= 0L) {
                long cap = Math.min(25L, Math.max(1L, remainingMs / 2L));
                pause = 1L + ThreadLocalRandom.current().nextLong(cap);
            } else {
                long maxJitter = Math.min(50L, Math.max(1L, hintMs / 4L));
                long jitter = ThreadLocalRandom.current().nextLong(maxJitter + 1L);
                pause = hintMs > Long.MAX_VALUE - jitter ? Long.MAX_VALUE : hintMs + jitter;
                if (hintMs < remainingMs && pause >= remainingMs) {
                    pause = hintMs;
                }
            }
            if (backoffMs > MIN_BUSY_BACKOFF_MILLIS) {
                long floorMs = backoffMs / 2L;
                if (pause < floorMs) {
                    pause = floorMs;
                }
            }
            return pause;
        }
        // Clients that start together are refused together, the jitter spreads out their next attempts.
        return backoffMs / 2L + ThreadLocalRandom.current().nextLong(backoffMs);
    }

    private static long computeWatchRetryAfterPauseMillis(long retryAfterMs) {
        if (retryAfterMs <= 0L) {
            return 1L + ThreadLocalRandom.current().nextLong(25L);
        }
        long clamped = Math.min(retryAfterMs, MAX_WATCH_RETRY_AFTER_MILLIS);
        long maxJitter = Math.min(50L, Math.max(1L, clamped / 4L));
        return Math.min(MAX_WATCH_RETRY_AFTER_MILLIS, clamped + ThreadLocalRandom.current().nextLong(maxJitter + 1L));
    }

    private static int countToAsk(EndpointAttemptState[] states) {
        int count = 0;
        for (int i = 0; i < states.length; i++) {
            if (states[i].shouldAsk()) {
                count++;
            }
        }
        return count;
    }

    private static int extractCloseCode(byte[] payload) {
        if (payload == null || payload.length < 2) {
            return -1;
        }
        return ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF);
    }

    private static String defaultUpgradeRefusalCode(int status) {
        switch (status) {
            case 401:
                return "unauthenticated";
            case 403:
                return "not_authorized";
            case 409:
                return "authority_mismatch";
            default:
                return "invalid_message";
        }
    }

    private static String describe(CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint, String what) {
        return "coordinator " + endpoint.hostHeader() + ' ' + what;
    }

    private static boolean isDefinitiveUpgradeRefusalStatus(int status) {
        return status == 400
                || status == 401
                || status == 403
                || status == 409
                || status == 413
                || status == 415
                || status == 422;
    }

    private static boolean isIpLiteral(String host) {
        return parseIpLiteralBytes(stripIpBrackets(host)) != null;
    }

    private static boolean isBusyReason(String reason) {
        return "capacity_exhausted".equals(reason) || "rate_limited".equals(reason);
    }

    private static boolean isSingleLbRetryableIo(IOException e) {
        if (e instanceof javax.net.ssl.SSLException) {
            return false;
        }
        if (e instanceof ConnectFailedException) {
            ConnectFailedException cfe = (ConnectFailedException) e;
            if (cfe.step != ConnectStep.UPGRADE) {
                return false;
            }
            Throwable cause = cfe.getCause();
            if (cause instanceof javax.net.ssl.SSLException) {
                return false;
            }
            return cause instanceof EOFException || cause instanceof SocketException;
        }
        return e instanceof EOFException || e instanceof SocketException;
    }

    private static boolean isSingleLbRetryableUpgrade(int status, String errorCode) {
        if (status == 429 || isBusyReason(errorCode)) {
            return true;
        }
        if (status == 503) {
            return errorCode == null || "authority_unavailable".equals(errorCode);
        }
        return false;
    }

    private static boolean isWatchRetryableErrorCode(String code) {
        return isBusyReason(code) || "authority_unavailable".equals(code);
    }

    private static Long minRetryAfterMillis(EndpointAttemptState[] states) {
        Long min = null;
        for (int i = 0; i < states.length; i++) {
            EndpointAttemptState st = states[i];
            if (!st.shouldAsk()) {
                continue;
            }
            if (st.retryAfterMs == null) {
                // At least one retryable peer gave no explicit retry_after_ms: fall back to
                // normal exponential backoff so another peer's large hint cannot starve or abort it.
                return null;
            }
            if (min == null || st.retryAfterMs.longValue() < min.longValue()) {
                min = st.retryAfterMs;
            }
        }
        return min;
    }

    private static boolean isValidSniHostName(String host) {
        if (host == null || host.isEmpty() || host.length() > 253 || isIpLiteral(host)) {
            return false;
        }
        int labelLen = 0;
        for (int i = 0, n = host.length(); i < n; i++) {
            char c = host.charAt(i);
            if (c == '.') {
                if (labelLen == 0 || host.charAt(i - 1) == '-') {
                    return false;
                }
                labelLen = 0;
            } else if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
                if (labelLen == 0 && c == '-') {
                    return false;
                }
                if (++labelLen > 63) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return labelLen > 0 && host.charAt(host.length() - 1) != '-';
    }

    private static LookupResult lookupFailed(
            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint,
            String reason,
            String what,
            Throwable cause
    ) {
        return LookupResult.unavailable(reason, false, describe(endpoint, what), cause);
    }

    private static boolean matchesIpSan(String target, byte[] targetIp, String san) {
        String unwrappedSan = stripIpBrackets(san);
        if (target.equals(unwrappedSan)) {
            return true;
        }
        if (targetIp != null) {
            byte[] sanIp = parseIpLiteralBytes(unwrappedSan);
            return sanIp != null && Arrays.equals(targetIp, sanIp);
        }
        return false;
    }

    private static boolean matchesSan(String target, String san, boolean allowWildcard) {
        if (target.equals(san)) {
            return true;
        }
        if (allowWildcard && san.startsWith("*.")) {
            String suffix = san.substring(1); // ".example.com"
            // RFC 6125: wildcard suffix must contain at least two non-empty labels (reject "*.", "*.com", "*..com", "*.com.").
            if (suffix.length() < 4
                    || suffix.charAt(1) == '.'
                    || suffix.charAt(suffix.length() - 1) == '.'
                    || suffix.indexOf('.', 1) < 0
                    || suffix.contains("..")) {
                return false;
            }
            int firstDot = target.indexOf('.');
            return firstDot > 0 && target.substring(firstDot).equals(suffix);
        }
        return false;
    }

    private static byte[] parseIpLiteralBytes(String raw) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        if (raw.indexOf(':') >= 0) {
            return parseIpv6Bytes(raw);
        }
        return parseIpv4Bytes(raw);
    }

    private static byte[] parseIpv4Bytes(String raw) {
        byte[] out = new byte[4];
        int octet = 0;
        int digits = 0;
        int parts = 0;
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (c == '.') {
                if (digits == 0 || parts >= 3) {
                    return null;
                }
                out[parts++] = (byte) octet;
                octet = 0;
                digits = 0;
            } else if (c >= '0' && c <= '9') {
                if (digits > 0 && octet == 0) {
                    return null;
                }
                octet = octet * 10 + (c - '0');
                if (octet > 255) {
                    return null;
                }
                digits++;
            } else {
                return null;
            }
        }
        if (digits == 0 || parts != 3) {
            return null;
        }
        out[3] = (byte) octet;
        return out;
    }

    private static byte[] parseIpv6Bytes(String raw) {
        int doubleColon = raw.indexOf("::");
        if (doubleColon >= 0 && raw.indexOf("::", doubleColon + 2) >= 0) {
            return null;
        }
        int[] head = new int[8];
        int headLen = 0;
        int[] tail = new int[8];
        int tailLen = 0;

        String left = doubleColon >= 0 ? raw.substring(0, doubleColon) : raw;
        String right = doubleColon >= 0 ? raw.substring(doubleColon + 2) : null;

        if (!left.isEmpty()) {
            headLen = parseIpv6Groups(left, head, doubleColon < 0);
            if (headLen < 0) {
                return null;
            }
        }
        if (right != null && !right.isEmpty()) {
            tailLen = parseIpv6Groups(right, tail, true);
            if (tailLen < 0) {
                return null;
            }
        }

        if (doubleColon < 0) {
            if (headLen != 8) {
                return null;
            }
        } else if (headLen + tailLen >= 8) {
            return null;
        }

        byte[] out = new byte[16];
        int idx = 0;
        for (int i = 0; i < headLen; i++) {
            out[idx++] = (byte) ((head[i] >> 8) & 0xFF);
            out[idx++] = (byte) (head[i] & 0xFF);
        }
        int zeroGroups = 8 - headLen - tailLen;
        idx += zeroGroups * 2;
        for (int i = 0; i < tailLen; i++) {
            out[idx++] = (byte) ((tail[i] >> 8) & 0xFF);
            out[idx++] = (byte) (tail[i] & 0xFF);
        }
        return out;
    }

    private static int parseIpv6Groups(String part, int[] dst, boolean allowIpv4Tail) {
        int count = 0;
        int start = 0;
        int len = part.length();
        while (start <= len) {
            int colon = part.indexOf(':', start);
            int end = colon < 0 ? len : colon;
            if (end == start) {
                return -1;
            }
            String token = part.substring(start, end);
            if (token.indexOf('.') >= 0) {
                if (!allowIpv4Tail || colon >= 0 || count > 6) {
                    return -1;
                }
                byte[] v4 = parseIpv4Bytes(token);
                if (v4 == null) {
                    return -1;
                }
                dst[count++] = ((v4[0] & 0xFF) << 8) | (v4[1] & 0xFF);
                dst[count++] = ((v4[2] & 0xFF) << 8) | (v4[3] & 0xFF);
                return count;
            }
            if (token.length() > 4 || count >= 8) {
                return -1;
            }
            int val = 0;
            for (int i = 0; i < token.length(); i++) {
                char c = token.charAt(i);
                int digit;
                if (c >= '0' && c <= '9') {
                    digit = c - '0';
                } else if (c >= 'a' && c <= 'f') {
                    digit = 10 + (c - 'a');
                } else if (c >= 'A' && c <= 'F') {
                    digit = 10 + (c - 'A');
                } else {
                    return -1;
                }
                val = (val << 4) | digit;
            }
            dst[count++] = val;
            if (colon < 0) {
                break;
            }
            start = colon + 1;
            if (start == len) {
                return -1;
            }
        }
        return count;
    }

    /**
     * Keeps the answer of a busy or unavailable coordinator that had no time to give another one: it says more than the timeout.
     */
    private static void recordTimeout(EndpointAttemptState state, LookupResult timeout) {
        if (state.failure == null) {
            state.failure = timeout;
            state.retryable = false;
            state.retryAfterMs = null;
        } else {
            state.retryAfterMs = null;
        }
    }

    /**
     * How much of the time left in a lookup coordinator {@code i} may stay silent, so that enough is left for the others.
     */
    private static long shareNanos(EndpointAttemptState[] states, int i, long remainingNanos) {
        int toAsk = countToAsk(states);
        if (states[i].failure != null) {
            // A coordinator that already answered is hardly silent now.
            return toAsk > 1 ? remainingNanos - remainingNanos / 5L : remainingNanos;
        }
        // The last one that was not asked yet leaves half to the retryable ones, which are asked again after it.
        int unasked = states.length - i;
        return remainingNanos / Math.max(unasked, Math.min(toAsk, 2));
    }

    private static String stripIpBrackets(String host) {
        if (host != null && host.length() >= 2 && host.charAt(0) == '[' && host.charAt(host.length() - 1) == ']') {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    /**
     * Asks the coordinators that gave no final answer yet once, in the listed order.
     *
     * @param states one entry per coordinator, updated with the answers that name no primary
     * @return the outcome of the lookup, or {@code null} when no coordinator decided it
     */
    private LookupResult askCoordinators(
            EndpointAttemptState[] states,
            long deadlineNanos,
            LookupAbortHandle abortHandle
    ) {
        List<CoordinatorDiscoveryConfig.CoordinatorEndpoint> endpoints = config.endpoints();
        final boolean singleEndpoint = endpoints.size() == 1;
        for (int i = 0, n = endpoints.size(); i < n; i++) {
            EndpointAttemptState state = states[i];
            if (!state.shouldAsk()) {
                continue;
            }
            if (closed.get() || Thread.currentThread().isInterrupted()) {
                return LookupResult.unavailable(closed.get() ? "client_closed" : "request_cancelled");
            }
            if (abortHandle.isAborted()) {
                return null;
            }
            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint = endpoints.get(i);
            if (remainingMillis(deadlineNanos) <= 0L) {
                recordTimeout(state, lookupFailed(endpoint, "request_timeout", "was not tried, the lookup ran out of time first", null));
                continue;
            }
            final int asked = i;
            LongSupplier shareDeadline = () -> shareDeadlineNanos(states, asked, deadlineNanos);

            DiscoveryWsConnection conn = null;
            try {
                int dialStartOffset = state.attempts++;
                conn = connectAndUpgrade(endpoint, shareDeadline, null, null, activeLookupSockets, dialStartOffset);
                long replyDeadlineNanos = shareDeadline.getAsLong();
                conn.tcpSocket.setReadDeadlineNanos(replyDeadlineNanos);
                String requestId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
                String requestJson = encodeLookupRequest(requestId);
                conn.sendText(requestJson);

                while (true) {
                    if (closed.get() || Thread.currentThread().isInterrupted()) {
                        return LookupResult.unavailable(closed.get() ? "client_closed" : "request_cancelled");
                    }
                    if (abortHandle.isAborted()) {
                        return null;
                    }
                    long readLeftMs = remainingMillis(replyDeadlineNanos);
                    if (readLeftMs <= 0L) {
                        recordTimeout(state, lookupFailed(endpoint, "request_timeout", "did not answer the lookup in time", null));
                        break;
                    }
                    WsFrame frame;
                    try {
                        frame = conn.readFrame((int) Math.min(250L, Math.min(readLeftMs, Integer.MAX_VALUE)));
                    } catch (SocketTimeoutException timeout) {
                        continue;
                    }
                    if (frame.kind == WsFrame.Kind.PING) {
                        conn.sendPong(frame.bytes);
                        continue;
                    }
                    if (frame.kind == WsFrame.Kind.PONG) {
                        continue;
                    }
                    if (frame.kind == WsFrame.Kind.CLOSE) {
                        int closeCode = extractCloseCode(frame.bytes);
                        conn.sendCloseQuietly(closeCode >= 0 ? closeCode : 1000);
                        state.recordFailure(
                                lookupFailed(
                                        endpoint,
                                        "authority_unavailable",
                                        "closed the connection before answering" + closeCodeSuffix(frame.bytes),
                                        null
                                ),
                                singleEndpoint && closeCode == CLOSE_GOING_AWAY,
                                null
                        );
                        break;
                    }
                    DecodedLookupFrame decoded = decodeLookupResponse(frame.bytes, requestId, conn.upgradeAuthorityHeader);
                    LookupResult result = decoded.result;
                    if (result.outcome() == LookupResult.Outcome.UNAVAILABLE) {
                        boolean retry = isBusyReason(result.reason())
                                || (singleEndpoint && "authority_unavailable".equals(result.reason()));
                        state.recordFailure(
                                LookupResult.unavailable(
                                        result.reason(),
                                        result.isQuorumUnavailable(),
                                        describe(endpoint, "replied " + result.reason()),
                                        null
                                ),
                                retry,
                                retry ? decoded.retryAfterMs : null
                        );
                        break;
                    }
                    if (result.outcome() == LookupResult.Outcome.REFUSED) {
                        state.recordFailure(
                                lookupRefused(
                                        result.errorCode(),
                                        result.reason(),
                                        describe(endpoint, "replied " + result.reason()),
                                        null
                                ),
                                false,
                                null
                        );
                        break;
                    }
                    return result;
                }
            } catch (UpgradeRefusedException e) {
                if (isDefinitiveUpgradeRefusalStatus(e.status)) {
                    state.recordFailure(
                            lookupRefused(
                                    e.errorCode != null ? e.errorCode : defaultUpgradeRefusalCode(e.status),
                                    e.getMessage(),
                                    describe(endpoint, "answered: " + e.getMessage()),
                                    e
                            ),
                            false,
                            null
                    );
                    continue;
                }
                String reason = e.errorCode != null
                        ? e.errorCode
                        : e.status == 429 ? "capacity_exhausted" : "authority_unavailable";
                boolean retry = isBusyReason(reason)
                        || (singleEndpoint && isSingleLbRetryableUpgrade(e.status, e.errorCode));
                state.recordFailure(
                        LookupResult.unavailable(
                                reason,
                                "authority_unavailable".equals(e.errorCode),
                                describe(endpoint, "answered: " + e.getMessage()),
                                e
                        ),
                        retry,
                        retry ? e.retryAfterMs : null
                );
            } catch (ManagedProtocolException e) {
                if (e.getKind() == ManagedProtocolException.Kind.REDIRECT_REFUSED) {
                    state.recordFailure(
                            LookupResult.refused("not_authorized", e.getMessage(), describe(endpoint, "redirected: " + e.getMessage()), e),
                            false,
                            null
                    );
                    continue;
                }
                LOG.warn("managed discovery protocol violation from {}: {}", endpoint, e.getMessage());
                state.recordFailure(
                        lookupFailed(endpoint, "authority_unavailable", "broke the discovery protocol: " + e.getMessage(), e),
                        false,
                        null
                );
            } catch (SocketTimeoutException e) {
                recordTimeout(state, lookupFailed(endpoint, "request_timeout", "timed out: " + e.getMessage(), e));
            } catch (IOException e) {
                if (closed.get()) {
                    return LookupResult.unavailable("client_closed");
                }
                if (Thread.currentThread().isInterrupted()) {
                    return LookupResult.unavailable("request_cancelled");
                }
                LOG.debug("managed discovery transport error from {}: {}", endpoint, e.getMessage());
                state.recordIoFailure(
                        lookupFailed(
                                endpoint,
                                "authority_unavailable",
                                e instanceof ConnectFailedException
                                        ? e.getMessage()
                                        : "dropped the connection before answering: " + e.getMessage(),
                                e
                        ),
                        singleEndpoint && isSingleLbRetryableIo(e)
                );
                if (abortHandle.isAborted()) {
                    return null;
                }
            } finally {
                if (conn != null) {
                    activeLookupSockets.remove(conn.tcpSocket);
                    activeLookupSocketsByThread.remove(Thread.currentThread(), conn.tcpSocket);
                    conn.closeQuietly();
                }
            }
        }
        return null;
    }

    private static List<LookupResult> collectAllFailures(EndpointAttemptState[] states) {
        List<LookupResult> out = new ArrayList<LookupResult>(states.length);
        for (int i = 0; i < states.length; i++) {
            if (states[i].failure != null) {
                out.add(states[i].failure);
            }
        }
        return out;
    }

    private static List<LookupResult> collectNonNullFailures(EndpointAttemptState[] states) {
        return collectAllFailures(states);
    }

    /**
     * The outcome of a lookup that no coordinator answered, one failure per coordinator. The first refusal in the listed
     * order decides it. A healthy follower replies {@code authority_unavailable} just like a coordinator without a quorum,
     * so such replies decide the outcome only when all coordinators gave one.
     */
    private LookupResult combineFailures(List<LookupResult> failures) {
        for (int i = 0, n = failures.size(); i < n; i++) {
            if (failures.get(i).isRefused()) {
                return failures.get(i);
            }
        }
        // health() shows only the start of the text: what went wrong for the client itself comes first.
        failures.sort(Comparator.comparing(LookupResult::isQuorumUnavailable));
        final LookupResult first = failures.get(0);
        final StringBuilder text = new StringBuilder();
        Throwable cause = null;
        boolean canComeFromTlsFiles = false;
        int i = 0;
        final int n = failures.size();
        for (; i < n && failures.get(i).isQuorumUnavailable() == first.isQuorumUnavailable(); i++) {
            LookupResult failure = failures.get(i);
            text.append(i > 0 ? "; " : "").append(failure.failure());
            Throwable failureCause = failure.failureCause();
            if (cause == null) {
                cause = failureCause;
            } else if (failureCause != null) {
                cause.addSuppressed(failureCause);
            }
            canComeFromTlsFiles |= failureCause instanceof ConnectFailedException
                    && ((ConnectFailedException) failureCause).canComeFromTlsFiles();
        }
        if (canComeFromTlsFiles) {
            text.append(tlsFilesNote());
        }
        for (; i < n; i++) {
            text.append("; ").append(failures.get(i).failure());
        }
        return LookupResult.unavailable(first.reason(), first.isQuorumUnavailable(), text.toString(), cause);
    }

    /**
     * @param stepDeadline gives the deadline for the dial with the TLS handshake, and after the handshake the one for
     *                     the whole answer to the upgrade. The dial alone starts no new step: the kernel accepts
     *                     connections for a coordinator that hangs.
     */
    private DiscoveryWsConnection connectAndUpgrade(
            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint,
            LongSupplier stepDeadline,
            AtomicReference<Socket> inFlightSocketRef,
            AtomicBoolean watchRunning,
            Set<Socket> trackedSockets,
            int dialStartOffset
    ) throws IOException {
        String basePath = endpoint.path();
        String capPath = appendPlannedUpgradeCap(basePath);
        boolean addedPlannedUpgradeCap = !capPath.equals(basePath);
        InetAddress[][] resolvedRef = new InetAddress[1][];
        int[] connectedAddrIdx = new int[]{-1};
        long[] upgradeDeadlineRef = new long[1];
        try {
            return connectAndUpgradeOnce(
                    endpoint,
                    capPath,
                    resolvedRef,
                    stepDeadline,
                    inFlightSocketRef,
                    watchRunning,
                    trackedSockets,
                    dialStartOffset,
                    connectedAddrIdx,
                    upgradeDeadlineRef
            );
        } catch (UpgradeRefusedException e) {
            if (!addedPlannedUpgradeCap || e.status != 400) {
                throw e;
            }
            boolean isLookup = watchRunning == null;
            if (isLookup) {
                LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(Thread.currentThread());
                if (abortHandle != null && abortHandle.isAborted()) {
                    throw new IOException("CoordinatorDiscoveryClient lookup aborted");
                }
            }
            if (closed.get()
                    || (watchRunning != null && !watchRunning.get())
                    || (isLookup && Thread.currentThread().isInterrupted())) {
                throw new IOException("CoordinatorDiscoveryClient operation cancelled or closed");
            }
            final long fallbackDeadline = upgradeDeadlineRef[0];
            if (remainingMillis(fallbackDeadline) <= 0L) {
                throw new SocketTimeoutException("discovery connect timed out before pre-Wave-U fallback");
            }
            LOG.debug(
                    "coordinator {} rejected ?caps={} with HTTP 400; retrying without ?caps= for pre-Wave-U compatibility",
                    endpoint,
                    ManagedDiscoveryClient.CAP_PLANNED_UPGRADE
            );
            int fallbackOffset = connectedAddrIdx[0] >= 0 ? connectedAddrIdx[0] : dialStartOffset;
            return connectAndUpgradeOnce(
                    endpoint,
                    basePath,
                    resolvedRef,
                    () -> fallbackDeadline,
                    inFlightSocketRef,
                    watchRunning,
                    trackedSockets,
                    fallbackOffset,
                    null,
                    null
            );
        }
    }

    private DiscoveryWsConnection connectAndUpgradeOnce(
            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint,
            String requestPath,
            InetAddress[][] resolvedRef,
            LongSupplier stepDeadline,
            AtomicReference<Socket> inFlightSocketRef,
            AtomicBoolean watchRunning,
            Set<Socket> trackedSockets,
            int dialStartOffset,
            int[] connectedAddrIdxOut,
            long[] upgradeDeadlineOut
    ) throws IOException {
        long deadlineNanos = stepDeadline.getAsLong();
        // Take the material once: the certificate and the identity header of one connection must match.
        final CoordinatorDiscoveryConfig.TlsMaterial tls = refreshTlsMaterial();
        long remainingMs = remainingMillis(deadlineNanos);
        if (remainingMs <= 0L) {
            throw new SocketTimeoutException("discovery connect timed out before dial");
        }
        CoordinatorSocket tcpSocket = null;
        Socket openSocket = null;
        ConnectStep step = ConnectStep.DIAL;
        final Thread currentThread = Thread.currentThread();
        final boolean isLookup = watchRunning == null;
        try {
            if (isLookup) {
                LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(currentThread);
                if (abortHandle != null && abortHandle.isAborted()) {
                    throw new IOException("CoordinatorDiscoveryClient lookup aborted");
                }
            }
            if (closed.get()
                    || (watchRunning != null && !watchRunning.get())
                    || (isLookup && currentThread.isInterrupted())) {
                throw new IOException("CoordinatorDiscoveryClient operation cancelled or closed");
            }
            String host = stripIpBrackets(endpoint.host());
            InetAddress[] resolvedAddrs = resolvedRef[0];
            if (resolvedAddrs == null) {
                resolvedAddrs = resolveUniqueAddresses(host);
                resolvedRef[0] = resolvedAddrs;
            }
            tcpSocket = dialResolvedAddresses(
                    resolvedAddrs,
                    host,
                    endpoint.port(),
                    deadlineNanos,
                    inFlightSocketRef,
                    watchRunning,
                    trackedSockets,
                    currentThread,
                    isLookup,
                    dialStartOffset,
                    connectedAddrIdxOut
            );
            openSocket = tcpSocket;
            step = ConnectStep.TLS;
            // Some TLS providers can check the certificate for an IP address only when the socket is created with it.
            SSLSocket socket = (SSLSocket) tls.sslContext.getSocketFactory().createSocket(tcpSocket, host, endpoint.port(), true);
            openSocket = socket;
            long hsLeftMs = remainingMillis(deadlineNanos);
            if (hsLeftMs <= 0L) {
                throw new SocketTimeoutException("discovery TLS handshake budget exhausted");
            }
            socket.setSoTimeout((int) Math.min(hsLeftMs, Integer.MAX_VALUE));
            SSLParameters params = socket.getSSLParameters();
            if (stripIpBrackets(endpoint.expectedTlsSan()).equalsIgnoreCase(host)) {
                params.setEndpointIdentificationAlgorithm("HTTPS");
            }
            if (isValidSniHostName(endpoint.expectedTlsSan())) {
                params.setServerNames(Collections.singletonList(new SNIHostName(endpoint.expectedTlsSan())));
            }
            socket.setSSLParameters(params);
            socket.startHandshake();
            step = ConnectStep.SERVER_NAME;
            verifyServerSan(socket.getSession(), endpoint.expectedTlsSan());

            step = ConnectStep.UPGRADE;
            deadlineNanos = stepDeadline.getAsLong();
            if (upgradeDeadlineOut != null) {
                upgradeDeadlineOut[0] = deadlineNanos;
            }
            tcpSocket.setReadDeadlineNanos(deadlineNanos);
            byte[] keyRaw = new byte[16];
            rng.nextBytes(keyRaw);
            String secKey = Base64.getEncoder().encodeToString(keyRaw);
            String expectedAccept = computeWebSocketAccept(secKey);
            String reqId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
            String expectedAuthority = scopePins.authorityId;

            StringBuilder req = new StringBuilder(384);
            req.append("GET ").append(requestPath).append(" HTTP/1.1\r\n")
                    .append("Host: ").append(endpoint.hostHeader()).append("\r\n")
                    .append("Upgrade: websocket\r\n")
                    .append("Connection: Upgrade\r\n")
                    .append("Sec-WebSocket-Key: ").append(secKey).append("\r\n")
                    .append("Sec-WebSocket-Version: 13\r\n");
            if (expectedAuthority != null) {
                req.append("X-QuestDB-Authority: ").append(expectedAuthority).append("\r\n");
            }
            if (tls.clientIdentity != null) {
                req.append("X-QuestDB-Identity: ").append(tls.clientIdentity).append("\r\n");
            }
            req.append("X-Request-ID: ").append(reqId).append("\r\n\r\n");

            OutputStream out = socket.getOutputStream();
            out.write(req.toString().getBytes(StandardCharsets.US_ASCII));
            out.flush();

            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 8192);
            byte[] headerBytes = readHttpHeaderBytes(in, config.maxHttpHeaderBytes(), socket, deadlineNanos, isLookup, closed);
            ParsedUpgradeHeaders parsed = parseUpgradeResponseHeaders(headerBytes, expectedAccept, expectedAuthority);

            if (parsed.status >= 300 && parsed.status <= 399) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.REDIRECT_REFUSED,
                        "coordinator discovery endpoint attempted HTTP redirect (" + parsed.status + ')'
                );
            }
            if (parsed.status != 101) {
                ErrorReply errReply = readOptionalErrorReply(in, parsed.contentLength, config.maxFrameBytes(), socket, deadlineNanos, isLookup, closed);
                String errorCode = errReply != null ? errReply.code : null;
                Long retryAfterMs = (errReply != null && errReply.retryAfterMs != null)
                        ? errReply.retryAfterMs
                        : parsed.retryAfterHeaderMs;
                throw new UpgradeRefusedException(parsed.status, errorCode, retryAfterMs);
            }
            return new DiscoveryWsConnection(tcpSocket, socket, in, out, rng, config.maxFrameBytes(), parsed.authorityHeader);
        } catch (Throwable e) {
            if (tcpSocket != null) {
                if (trackedSockets != null) {
                    trackedSockets.remove(tcpSocket);
                }
                if (isLookup) {
                    activeLookupSocketsByThread.remove(currentThread, tcpSocket);
                }
            }
            if (openSocket != null) {
                if (openSocket instanceof SSLSocket && e instanceof UpgradeRefusedException) {
                    try {
                        openSocket.setSoTimeout(1);
                    } catch (IOException ignored) {
                        // ignore
                    }
                }
                try {
                    openSocket.close();
                } catch (IOException ignored) {
                    // ignore
                }
            }
            if (e instanceof SocketTimeoutException || e instanceof UpgradeRefusedException) {
                throw (IOException) e;
            }
            if (e instanceof javax.net.ssl.SSLException && e.getCause() instanceof SocketTimeoutException) {
                // Older JDKs report a handshake timeout as an SSLException.
                throw (SocketTimeoutException) e.getCause();
            }
            if (e instanceof IOException) {
                throw new ConnectFailedException(step, (IOException) e, tls.clientIdentity != null);
            }
            if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            }
            throw (Error) e;
        } finally {
            if (inFlightSocketRef != null && tcpSocket != null) {
                inFlightSocketRef.compareAndSet(tcpSocket, null);
            }
        }
    }

    private CoordinatorSocket dialResolvedAddresses(
            InetAddress[] resolvedAddrs,
            String host,
            int port,
            long deadlineNanos,
            AtomicReference<Socket> inFlightSocketRef,
            AtomicBoolean watchRunning,
            Set<Socket> trackedSockets,
            Thread currentThread,
            boolean isLookup,
            int dialStartOffset,
            int[] connectedAddrIdxOut
    ) throws IOException {
        IOException nonTimeoutError = null;
        SocketTimeoutException timeoutError = null;
        int nonTimeoutSuppressed = 0;
        int timeoutSuppressed = 0;
        final int startIdx = resolvedAddrs.length > 1
                ? Math.floorMod(dialStartOffset, resolvedAddrs.length)
                : 0;
        for (int stepIdx = 0; stepIdx < resolvedAddrs.length; stepIdx++) {
            int addrIdx = (startIdx + stepIdx) % resolvedAddrs.length;
            if (isLookup) {
                LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(currentThread);
                if (abortHandle != null && abortHandle.isAborted()) {
                    throw new IOException("CoordinatorDiscoveryClient lookup aborted");
                }
            }
            if (closed.get()
                    || (watchRunning != null && !watchRunning.get())
                    || (isLookup && currentThread.isInterrupted())) {
                throw new IOException("CoordinatorDiscoveryClient operation cancelled or closed");
            }
            long addrRemainingMs = remainingMillis(deadlineNanos);
            if (addrRemainingMs <= 0L) {
                if (timeoutError != null) {
                    if (nonTimeoutError != null && timeoutSuppressed < MAX_SUPPRESSED_DIAL_ERRORS) {
                        timeoutError.addSuppressed(nonTimeoutError);
                    }
                    throw timeoutError;
                }
                SocketTimeoutException exhausted = new SocketTimeoutException("discovery connect timed out before dial");
                if (nonTimeoutError != null) {
                    exhausted.addSuppressed(nonTimeoutError);
                }
                throw exhausted;
            }
            int remainingIps = resolvedAddrs.length - stepIdx;
            long perIpTimeoutMs = remainingIps > 1
                    ? Math.min(Math.max(1L, addrRemainingMs / remainingIps), MAX_PER_IP_CONNECT_TIMEOUT_MILLIS)
                    : addrRemainingMs;
            CoordinatorSocket candidate = new CoordinatorSocket();
            candidate.setReadDeadlineNanos(deadlineNanos);
            try {
                if (inFlightSocketRef != null) {
                    inFlightSocketRef.set(candidate);
                }
                if (trackedSockets != null) {
                    trackedSockets.add(candidate);
                }
                if (isLookup) {
                    activeLookupSocketsByThread.put(currentThread, candidate);
                    LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(currentThread);
                    if (abortHandle != null && abortHandle.isAborted()) {
                        throw new IOException("CoordinatorDiscoveryClient lookup aborted");
                    }
                }
                if (closed.get()
                        || (watchRunning != null && !watchRunning.get())
                        || (isLookup && currentThread.isInterrupted())) {
                    throw new IOException("CoordinatorDiscoveryClient operation cancelled or closed");
                }
                candidate.setTcpNoDelay(true);
                socketConnector.connect(
                        candidate,
                        new InetSocketAddress(resolvedAddrs[addrIdx], port),
                        (int) Math.min(perIpTimeoutMs, Integer.MAX_VALUE)
                );
                if (connectedAddrIdxOut != null) {
                    connectedAddrIdxOut[0] = addrIdx;
                }
                return candidate;
            } catch (IOException dialErr) {
                unregisterCandidateSocket(candidate, inFlightSocketRef, trackedSockets, currentThread, isLookup);
                try {
                    candidate.close();
                } catch (IOException ignored) {
                    // ignore
                }
                if (closed.get()
                        || (watchRunning != null && !watchRunning.get())
                        || (isLookup && currentThread.isInterrupted())) {
                    throw dialErr;
                }
                if (isLookup) {
                    LookupAbortHandle abortHandle = activeLookupAbortsByThread.get(currentThread);
                    if (abortHandle != null && abortHandle.isAborted()) {
                        throw dialErr;
                    }
                }
                if (dialErr instanceof SocketTimeoutException) {
                    if (timeoutError == null) {
                        timeoutError = (SocketTimeoutException) dialErr;
                    } else if (timeoutSuppressed < MAX_SUPPRESSED_DIAL_ERRORS) {
                        timeoutError.addSuppressed(dialErr);
                        timeoutSuppressed++;
                    }
                } else {
                    if (nonTimeoutError == null) {
                        nonTimeoutError = dialErr;
                    } else if (nonTimeoutSuppressed < MAX_SUPPRESSED_DIAL_ERRORS) {
                        nonTimeoutError.addSuppressed(dialErr);
                        nonTimeoutSuppressed++;
                    }
                }
            } catch (Throwable t) {
                unregisterCandidateSocket(candidate, inFlightSocketRef, trackedSockets, currentThread, isLookup);
                try {
                    candidate.close();
                } catch (IOException ignored) {
                    // ignore
                }
                throw t;
            }
        }
        if (remainingMillis(deadlineNanos) <= 0L && timeoutError != null) {
            if (nonTimeoutError != null && timeoutSuppressed < MAX_SUPPRESSED_DIAL_ERRORS) {
                timeoutError.addSuppressed(nonTimeoutError);
            }
            throw timeoutError;
        }
        if (nonTimeoutError != null) {
            if (timeoutError != null && nonTimeoutSuppressed < MAX_SUPPRESSED_DIAL_ERRORS) {
                nonTimeoutError.addSuppressed(timeoutError);
            }
            throw nonTimeoutError;
        }
        throw timeoutError != null ? timeoutError : new UnknownHostException(host);
    }

    private void unregisterCandidateSocket(
            Socket candidate,
            AtomicReference<Socket> inFlightSocketRef,
            Set<Socket> trackedSockets,
            Thread currentThread,
            boolean isLookup
    ) {
        if (trackedSockets != null) {
            trackedSockets.remove(candidate);
        }
        if (isLookup) {
            activeLookupSocketsByThread.remove(currentThread, candidate);
        }
        if (inFlightSocketRef != null) {
            inFlightSocketRef.compareAndSet(candidate, null);
        }
    }

    private InetAddress[] resolveUniqueAddresses(String host) throws UnknownHostException {
        InetAddress[] raw;
        try {
            raw = hostResolver.resolveAll(host);
        } catch (UnknownHostException e) {
            if (host.equals(e.getMessage())) {
                throw e;
            }
            // Match Socket.connect(new InetSocketAddress(host, port)), which always reports the
            // host name regardless of OS/locale DNS error phrasing (Unix "host: ...", Windows
            // "No such host is known (host)", or custom resolvers), while preserving the original
            // resolver exception as the cause for diagnostics.
            UnknownHostException normalized = new UnknownHostException(host);
            normalized.initCause(e);
            throw normalized;
        }
        if (raw == null || raw.length == 0) {
            throw new UnknownHostException(host);
        }
        if (raw.length == 1) {
            if (raw[0] == null) {
                throw new UnknownHostException(host);
            }
            return raw;
        }
        LinkedHashSet<InetAddress> unique = new LinkedHashSet<InetAddress>(Math.min(raw.length, MAX_RESOLVED_IPS));
        for (int i = 0; i < raw.length && unique.size() < MAX_RESOLVED_IPS; i++) {
            InetAddress addr = raw[i];
            if (addr != null) {
                unique.add(addr);
            }
        }
        if (unique.isEmpty()) {
            throw new UnknownHostException(host);
        }
        return unique.toArray(new InetAddress[unique.size()]);
    }

    private DecodedLookupFrame decodeLookupResponse(byte[] bytes, String expectedRequestId, String upgradeAuthorityHeader) {
        Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
        return decodeLookupResponse(obj, expectedRequestId, upgradeAuthorityHeader);
    }

    private DecodedLookupFrame decodeLookupResponse(
            Map<String, Object> obj,
            String expectedRequestId,
            String upgradeAuthorityHeader
    ) {
        validateMc1Format(obj);
        if (obj.containsKey("error")) {
            ErrorReply err = decodeErrorReply(obj, expectedRequestId);
            if ("authority_unavailable".equals(err.code)
                    || "capacity_exhausted".equals(err.code)
                    || "rate_limited".equals(err.code)) {
                return new DecodedLookupFrame(LookupResult.unavailable(err.code), err.retryAfterMs);
            }
            return new DecodedLookupFrame(LookupResult.refused(err.code, err.code), err.retryAfterMs);
        }
        StrictMc1Json.requireExactKeys(
                obj,
                "DiscoveryLookupReply",
                "format",
                "request_id",
                "outcome",
                "cursor",
                "projection",
                "reason"
        );
        String reqId = StrictMc1Json.requireString(obj, "request_id", "DiscoveryLookupReply");
        if (!expectedRequestId.equals(reqId)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.REQUEST_ID_MISMATCH,
                    "lookup reply request_id mismatch"
            );
        }
        String outcome = StrictMc1Json.requireString(obj, "outcome", "DiscoveryLookupReply");
        String reason = requireCode(obj, "reason", "DiscoveryLookupReply");
        Object cursorVal = obj.get("cursor");
        Object projectionVal = obj.get("projection");

        if ("ok".equals(outcome)) {
            if (!(cursorVal instanceof Map) || !(projectionVal instanceof Map) || !"none".equals(reason)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "ok topology lookup reply requires non-null cursor, projection, and reason='none'"
                );
            }
            @SuppressWarnings("unchecked")
            ManagedCursor cursor = ManagedCursor.fromJsonMap((Map<String, Object>) cursorVal);
            @SuppressWarnings("unchecked")
            DiscoverySnapshot snapshot = DiscoverySnapshot.fromJsonMap((Map<String, Object>) projectionVal);
            if (upgradeAuthorityHeader != null && !upgradeAuthorityHeader.equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "X-QuestDB-Authority header does not match cursor authority_id"
                );
            }
            validateAndPinCoherence(cursor, snapshot);
            return new DecodedLookupFrame(LookupResult.ok(snapshot, cursor), null);
        }
        if ("unavailable".equals(outcome)) {
            if (cursorVal != null || projectionVal != null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "unavailable lookup reply MUST carry null cursor and null projection"
                );
            }
            return new DecodedLookupFrame(LookupResult.unavailable(reason), null);
        }
        if ("refused".equals(outcome)) {
            if (cursorVal != null || projectionVal != null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "refused lookup reply MUST carry null cursor and null projection"
                );
            }
            return new DecodedLookupFrame(LookupResult.refused(mapReasonToErrorCode(reason), reason), null);
        }
        throw new ManagedProtocolException(
                ManagedProtocolException.Kind.INVALID_JSON,
                "unknown lookup outcome: " + StrictMc1Json.codeOrLength(outcome)
        );
    }

    private String encodeLookupRequest(String requestId) {
        ScopePins pins = this.scopePins;
        Map<String, Object> payload = new LinkedHashMap<String, Object>(4);
        payload.put("authority_id", pins.authorityId);
        payload.put("cluster", pins.cluster);
        payload.put("database_id", pins.databaseId);
        payload.put("storage_namespace", pins.storageNamespace);
        return encodeEnvelope(requestId, payload);
    }

    private String encodeWatchSubscribeRequest(String requestId, ManagedCursor resumeAfter, ScopePins pins) {
        String effectiveDatabaseId = pins.databaseId;
        if (effectiveDatabaseId == null && resumeAfter != null) {
            effectiveDatabaseId = resumeAfter.databaseId();
        }
        Map<String, Object> payload = new LinkedHashMap<String, Object>(5);
        payload.put("authority_id", pins.authorityId);
        payload.put("cluster", pins.cluster);
        payload.put("database_id", effectiveDatabaseId);
        payload.put("resume_after", resumeAfter == null ? null : resumeAfter.toJsonMap());
        payload.put("storage_namespace", pins.storageNamespace);
        return encodeEnvelope(requestId, payload);
    }

    private String encodeEnvelope(String requestId, Map<String, Object> payload) {
        Map<String, Object> env = new LinkedHashMap<String, Object>(3);
        env.put("format", StrictMc1Json.FORMAT_MC1);
        env.put("payload", payload);
        env.put("request_id", requestId);
        String json = StrictMc1Json.encodeCanonical(env);
        int maxRequestBytes = Math.min(config.maxFrameBytes(), CoordinatorDiscoveryConfig.MAX_REQUEST_FRAME_BYTES);
        if (json.length() > maxRequestBytes) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "encoded mc/1 request exceeds " + maxRequestBytes + " bytes"
            );
        }
        return json;
    }

    private LookupResult lookupRefused(String errorCode, String reason, String failure, Throwable cause) {
        // Other codes are not about the client certificate.
        boolean canComeFromTlsFiles = "not_authorized".equals(errorCode) || "unauthenticated".equals(errorCode);
        return LookupResult.refused(errorCode, reason, canComeFromTlsFiles ? failure + tlsFilesNote() : failure, cause);
    }

    /**
     * Returns what the next coordinator connection must present. Reads the PEM files again and keeps the last
     * good set while they are unusable, for example in the middle of a rotation. Lookups and watches both come
     * here for every connection, so a reason that stays the same is logged only from time to time.
     */
    private CoordinatorDiscoveryConfig.TlsMaterial refreshTlsMaterial() {
        DiscoveryConnectConfig files = config.connectConfig();
        if (files == null) {
            return tlsMaterial;
        }
        synchronized (tlsMaterialLock) {
            CoordinatorDiscoveryConfig.TlsMaterial current = tlsMaterial;
            try {
                tlsMaterial = CoordinatorDiscoveryConfig.TlsMaterial.load(files, current);
                tlsReloadFailure = null;
                if (tlsMaterial != current) {
                    if (files.discoveryTlsCert() != null) {
                        LOG.info("managed discovery loaded rotated TLS files [discovery_tls_cert={}]", files.discoveryTlsCert());
                    } else {
                        LOG.info("managed discovery loaded rotated TLS roots [roots={}]", files.effectiveDiscoveryTlsRoots());
                    }
                }
            } catch (RuntimeException e) {
                if (e.getCause() instanceof ClosedByInterruptException) {
                    // The caller stops at the interrupt, which says nothing about the files.
                    return current;
                }
                // The message of any other exception can quote the files.
                String failure = e instanceof ManagedDiscoveryConfigException ? e.getMessage() : e.getClass().getName();
                long now = nanoClock.getAsLong();
                if (!failure.equals(tlsReloadFailure) || now - tlsReloadWarnedNanos >= TLS_RELOAD_WARN_INTERVAL_NANOS) {
                    LOG.warn("managed discovery cannot use the TLS files on disk, keeping the last good set: {}", failure);
                    tlsReloadWarnedNanos = now;
                }
                tlsReloadFailure = failure;
            }
            return tlsMaterial;
        }
    }

    private long remainingMillis(long deadlineNanos) {
        long remNanos = deadlineNanos - nanoClock.getAsLong();
        if (remNanos <= 0L) {
            return 0L;
        }
        return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remNanos));
    }

    /**
     * The deadline until which coordinator {@code i} may stay silent, counted from now and never after the end of the
     * lookup. A lookup takes a new one at each sign of life: the TLS handshake is done, the upgrade is answered. A slow
     * coordinator gets the time that it needs this way. A silent one costs a single share, and up to three when it goes
     * silent after a sign of life. Pings and parts of an answer are none, or they could use up the whole lookup.
     */
    private long shareDeadlineNanos(EndpointAttemptState[] states, int i, long lookupDeadlineNanos) {
        long now = nanoClock.getAsLong();
        return now + shareNanos(states, i, lookupDeadlineNanos - now);
    }

    private String tlsFilesNote() {
        String failure = tlsReloadFailure;
        return failure == null ? "" : "; the TLS files on disk are unusable: " + failure;
    }

    private void validateAndPinCoherence(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        synchronized (scopePinLock) {
            validateCoherenceLocked(cursor, snapshot, true);
        }
    }

    private void validateCoherenceLocked(ManagedCursor cursor, DiscoverySnapshot snapshot, boolean commitPins) {
        ScopePins pins = this.scopePins;
        String expectedAuth = pins.authorityId;
        if (expectedAuth != null) {
            if (!expectedAuth.equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "cursor authority_id does not match pinned authority"
                );
            }
        }
        String expectedDb = pins.databaseId;
        if (expectedDb != null && cursor.databaseId() != null && !expectedDb.equals(cursor.databaseId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "cursor database_id does not match expected database_id"
            );
        }
        if (cursor.databaseId() == null && !snapshot.servers().isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "pre-bind cursor (database_id=null) cannot advertise discovery servers"
            );
        }

        PrimaryProjection primary = snapshot.primary();
        String bindingCluster = null;
        String bindingNs = null;
        if (primary.kind() == PrimaryProjection.Kind.ACTIVE) {
            ManagedBinding binding = primary.binding();
            if (!binding.scope().authorityId().equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "binding authority_id does not match cursor authority_id"
                );
            }
            if (expectedAuth != null && !binding.scope().authorityId().equals(expectedAuth)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "binding authority_id does not match pinned authority"
                );
            }
            String expectedCluster = pins.cluster;
            if (expectedCluster != null && !expectedCluster.equals(binding.scope().cluster())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding cluster does not match configured cluster"
                );
            }
            bindingCluster = binding.scope().cluster();

            String expectedNs = pins.storageNamespace;
            String ns = binding.scope().storageNamespace();
            if (expectedNs != null && !expectedNs.equals(ns)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding storage_namespace does not match configured scope"
                );
            }
            if (!CoordinatorDiscoveryConfig.UNBOUND_STORAGE_NAMESPACE.equals(ns)) {
                bindingNs = ns;
            }
            if (expectedDb != null && !expectedDb.equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "binding database_id does not match expected database_id"
                );
            }
            if (cursor.databaseId() == null || !cursor.databaseId().equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "cursor database_id does not match binding database_id"
                );
            }
        }

        if (commitPins) {
            String nextAuth = expectedAuth != null ? expectedAuth : cursor.authorityId();
            String nextCluster = pins.cluster != null ? pins.cluster : bindingCluster;
            String nextNs = pins.storageNamespace != null ? pins.storageNamespace : bindingNs;
            String nextDb = expectedDb != null ? expectedDb : cursor.databaseId();
            if (!Objects.equals(nextAuth, pins.authorityId)
                    || !Objects.equals(nextCluster, pins.cluster)
                    || !Objects.equals(nextNs, pins.storageNamespace)
                    || !Objects.equals(nextDb, pins.databaseId)) {
                this.scopePins = new ScopePins(nextAuth, nextCluster, nextNs, nextDb);
            }
        }
    }

    private void validateCursorAgainstPins(ManagedCursor cursor) {
        ScopePins pins = this.scopePins;
        String expectedAuth = pins.authorityId;
        if (expectedAuth != null && !expectedAuth.equals(cursor.authorityId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                    "cursor authority_id does not match configured authority"
            );
        }
        String expectedDb = pins.databaseId;
        if (expectedDb != null && cursor.databaseId() != null && !expectedDb.equals(cursor.databaseId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "cursor database_id does not match expected database_id"
            );
        }
    }

    private static ErrorReply decodeErrorReply(Map<String, Object> obj, String expectedRequestId) {
        StrictMc1Json.requireExactKeys(obj, "WireErrorReply", "format", "request_id", "error");
        String reqId = StrictMc1Json.optionalNullableString(obj, "request_id", "WireErrorReply");
        if (reqId != null) {
            StrictMc1Json.validateLowerUuid(reqId, "WireErrorReply.request_id");
            if (expectedRequestId != null && !expectedRequestId.equals(reqId)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.REQUEST_ID_MISMATCH,
                        "error reply request_id mismatch"
                );
            }
        }
        Map<String, Object> errBody = StrictMc1Json.requireObject(obj, "error", "WireErrorReply");
        StrictMc1Json.requireExactKeys(errBody, "ErrorBody", "code", "operation_id", "retry_after_ms");
        Object retryRaw = errBody.get("retry_after_ms");
        Long retryAfterMs = null;
        if (retryRaw != null) {
            if (!(retryRaw instanceof Long)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "ErrorBody.retry_after_ms must be an unsigned integer or null"
                );
            }
            long val = ((Long) retryRaw).longValue();
            if (val < 0L || val > 0xFFFFFFFFL) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "ErrorBody.retry_after_ms out of u32 range"
                );
            }
            retryAfterMs = Long.valueOf(val);
        }
        return new ErrorReply(requireCode(errBody, "code", "ErrorBody"), retryAfterMs);
    }

    private static String mapReasonToErrorCode(String reason) {
        if ("identity_conflict".equals(reason)
                || "stale_incarnation".equals(reason)
                || "superseded".equals(reason)
                || "storage_conflict".equals(reason)
                || "history_missing".equals(reason)
                || "capacity_exhausted".equals(reason)
                || "unsupported_configuration".equals(reason)
                || "persistence_failed".equals(reason)
                || "persistence_uncertain".equals(reason)
                || "authority_unavailable".equals(reason)
                || "authority_mismatch".equals(reason)
                || "invalid_message".equals(reason)
                || "unauthenticated".equals(reason)) {
            return reason;
        }
        return "not_authorized";
    }

    private static ParsedUpgradeHeaders parseUpgradeResponseHeaders(
            byte[] raw,
            String expectedAccept,
            String expectedAuthority
    ) {
        String text = new String(raw, StandardCharsets.US_ASCII);
        if (!text.endsWith("\r\n\r\n")) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                    "missing CRLFCRLF terminator in HTTP upgrade response"
            );
        }
        String body = text.substring(0, text.length() - 4);
        String[] lines = body.split("\r\n", -1);
        if (lines.length == 0) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                    "empty HTTP upgrade response"
            );
        }
        String[] statusParts = lines[0].split(" ", 3);
        if (statusParts.length < 2 || !"HTTP/1.1".equals(statusParts[0]) || statusParts[1].length() != 3) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                    "malformed HTTP/1.1 status line"
            );
        }
        int status;
        try {
            status = Integer.parseInt(statusParts[1]);
        } catch (NumberFormatException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                    "invalid HTTP status code"
            );
        }

        boolean upgradeOk = false;
        boolean connectionOk = false;
        String acceptVal = null;
        int contentLength = -1;
        String authorityVal = null;
        Long retryAfterHeaderMs = null;

        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            if (line.isEmpty() || line.charAt(0) == ' ' || line.charAt(0) == '\t') {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                        "folded or empty HTTP header line"
                );
            }
            int colon = line.indexOf(':');
            if (colon <= 0) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                        "HTTP header missing ':'"
                );
            }
            String name = line.substring(0, colon).trim();
            String value = line.substring(colon + 1).trim();
            if (status == 101) {
                if ("upgrade".equalsIgnoreCase(name)) {
                    if (!"websocket".equalsIgnoreCase(value)) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "Upgrade header is not websocket"
                        );
                    }
                    upgradeOk = true;
                } else if ("connection".equalsIgnoreCase(name)) {
                    String[] tokens = value.split(",");
                    for (int t = 0; t < tokens.length; t++) {
                        if ("upgrade".equalsIgnoreCase(tokens[t].trim())) {
                            connectionOk = true;
                            break;
                        }
                    }
                } else if ("sec-websocket-accept".equalsIgnoreCase(name)) {
                    if (acceptVal != null) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "duplicate Sec-WebSocket-Accept header"
                        );
                    }
                    acceptVal = value;
                } else if ("sec-websocket-extensions".equalsIgnoreCase(name)) {
                    if (!value.isEmpty()) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "unnegotiated Sec-WebSocket-Extensions header"
                        );
                    }
                } else if ("x-questdb-authority".equalsIgnoreCase(name)) {
                    if (authorityVal != null || (expectedAuthority != null && !expectedAuthority.equals(value))) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                                "X-QuestDB-Authority header mismatch"
                        );
                    }
                    try {
                        StrictMc1Json.validateLowerUuid(value, "X-QuestDB-Authority");
                    } catch (ManagedProtocolException e) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                                e.getMessage()
                        );
                    }
                    authorityVal = value;
                }
            }
            if ("content-length".equalsIgnoreCase(name)) {
                int parsedLen;
                try {
                    parsedLen = Integer.parseInt(value);
                } catch (NumberFormatException e) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                            "invalid Content-Length header"
                    );
                }
                if (parsedLen < 0 || (contentLength >= 0 && contentLength != parsedLen)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                            "conflicting Content-Length header"
                    );
                }
                contentLength = parsedLen;
            } else if ("retry-after".equalsIgnoreCase(name) && status != 101 && retryAfterHeaderMs == null) {
                retryAfterHeaderMs = parseRetryAfterSecondsHeader(value);
            }
        }

        if (status == 101) {
            if (!upgradeOk || !connectionOk || !expectedAccept.equals(acceptVal)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                        "invalid 101 Switching Protocols WebSocket headers"
                );
            }
        }
        return new ParsedUpgradeHeaders(status, contentLength, authorityVal, retryAfterHeaderMs);
    }

    private static Long parseRetryAfterSecondsHeader(String value) {
        if (value == null || value.isEmpty() || value.length() > 10) {
            return null;
        }
        for (int i = 0, n = value.length(); i < n; i++) {
            char c = value.charAt(i);
            if (c < '0' || c > '9') {
                return null;
            }
        }
        try {
            long seconds = Long.parseLong(value);
            if (seconds < 0L || seconds > 3_600L) {
                return seconds > 3_600L ? Long.valueOf(3_600_000L) : null;
            }
            return Long.valueOf(seconds * 1_000L);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private byte[] readHttpHeaderBytes(
            InputStream in,
            int maxHeaderBytes,
            SSLSocket socket,
            long deadlineNanos,
            boolean checkInterrupt,
            AtomicBoolean closedFlag
    ) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(1024);
        int state = 0;
        long lastTimeoutUpdateNanos = 0L;
        int lastSoTimeoutMs = -1;
        while (true) {
            if (closedFlag.get() || (checkInterrupt && Thread.currentThread().isInterrupted())) {
                throw new IOException("discovery HTTP upgrade cancelled or closed");
            }
            long now = nanoClock.getAsLong();
            long remNanos = deadlineNanos - now;
            if (remNanos <= 0L) {
                throw new SocketTimeoutException("discovery HTTP upgrade headers timed out");
            }
            if (lastTimeoutUpdateNanos == 0L || now - lastTimeoutUpdateNanos >= 5_000_000L) {
                long remMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remNanos));
                long boundedMs = checkInterrupt ? Math.min(250L, remMs) : remMs;
                int soTimeoutMs = (int) Math.min(boundedMs, Integer.MAX_VALUE);
                if (soTimeoutMs != lastSoTimeoutMs) {
                    socket.setSoTimeout(soTimeoutMs);
                    lastSoTimeoutMs = soTimeoutMs;
                }
                lastTimeoutUpdateNanos = now;
            }
            int b;
            try {
                b = in.read();
            } catch (SocketTimeoutException timeout) {
                if (checkInterrupt && remainingMillis(deadlineNanos) > 0L) {
                    continue;
                }
                throw timeout;
            }
            if (b < 0) {
                throw new EOFException("EOF before end of HTTP upgrade response headers");
            }
            buf.write(b);
            if (buf.size() > maxHeaderBytes) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.HEADER_TOO_LARGE,
                        "HTTP upgrade response headers exceed " + maxHeaderBytes + " bytes"
                );
            }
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

    private ErrorReply readOptionalErrorReply(
            InputStream in,
            int contentLength,
            int maxBytes,
            SSLSocket socket,
            long deadlineNanos,
            boolean checkInterrupt,
            AtomicBoolean closedFlag
    ) {
        if (contentLength <= 0 || contentLength > maxBytes) {
            return null;
        }
        try {
            byte[] body = new byte[contentLength];
            int off = 0;
            int lastSoTimeoutMs = -1;
            long lastTimeoutUpdateNanos = 0L;
            while (off < contentLength) {
                if (closedFlag.get() || (checkInterrupt && Thread.currentThread().isInterrupted())) {
                    return null;
                }
                long now = nanoClock.getAsLong();
                long remNanos = deadlineNanos - now;
                if (remNanos <= 0L) {
                    return null;
                }
                if (lastTimeoutUpdateNanos == 0L || now - lastTimeoutUpdateNanos >= 5_000_000L) {
                    long remMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remNanos));
                    long boundedMs = checkInterrupt ? Math.min(250L, remMs) : remMs;
                    int soTimeoutMs = (int) Math.min(boundedMs, Integer.MAX_VALUE);
                    if (soTimeoutMs != lastSoTimeoutMs) {
                        socket.setSoTimeout(soTimeoutMs);
                        lastSoTimeoutMs = soTimeoutMs;
                    }
                    lastTimeoutUpdateNanos = now;
                }
                int n;
                try {
                    n = in.read(body, off, contentLength - off);
                } catch (SocketTimeoutException timeout) {
                    if (checkInterrupt && remainingMillis(deadlineNanos) > 0L) {
                        continue;
                    }
                    return null;
                }
                if (n < 0) {
                    return null;
                }
                off += n;
            }
            Map<String, Object> obj = StrictMc1Json.parseObject(body, maxBytes);
            validateMc1Format(obj);
            if (obj.containsKey("error")) {
                return decodeErrorReply(obj, null);
            }
        } catch (Exception ignored) {
            // Best-effort structured error extraction.
        }
        return null;
    }

    /**
     * Reads a reason or an error code. Other text in its place can echo a configured value, and codes end up in logs
     * and exceptions.
     */
    private static String requireCode(Map<String, Object> parent, String key, String context) {
        String raw = StrictMc1Json.requireString(parent, key, context);
        return StrictMc1Json.isCode(raw) ? raw : MALFORMED_CODE;
    }

    private static void validateMc1Format(Map<String, Object> obj) {
        String fmt = StrictMc1Json.requireString(obj, "format", "mc/1");
        if (!StrictMc1Json.FORMAT_MC1.equals(fmt)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.UNSUPPORTED_FORMAT,
                    "unsupported mc/1 format: " + StrictMc1Json.codeOrLength(fmt)
            );
        }
    }

    private enum ConnectStep {
        DIAL,
        TLS,
        SERVER_NAME,
        UPGRADE
    }

    /**
     * A coordinator connection that failed before it was usable; the message names the step.
     */
    private static final class ConnectFailedException extends IOException {
        private final ConnectStep step;

        private ConnectFailedException(ConnectStep step, IOException cause, boolean usesMtls) {
            super(describe(step, cause, usesMtls), cause);
            this.step = step;
        }

        private static String describe(ConnectStep step, IOException cause, boolean usesMtls) {
            String message = String.valueOf(cause.getMessage());
            switch (step) {
                case DIAL:
                    return "could not be reached: " + (cause instanceof UnknownHostException ? "unknown host " : "") + message;
                case TLS:
                    if (usesMtls && (cause instanceof SocketException || cause.getCause() instanceof SocketException)) {
                        return "did not complete the TLS handshake, it may have rejected the client certificate: " + message;
                    }
                    return "failed the TLS handshake: " + message;
                case SERVER_NAME:
                    return "failed the TLS handshake: " + message;
                default:
                    if (usesMtls) {
                        return message.contains("Received fatal alert")
                                ? "rejected the client certificate: " + message
                                : "closed the connection without an answer, it may have rejected the client certificate: " + message;
                    }
                    return message.contains("Received fatal alert")
                            ? "rejected the TLS connection (coordinator may require discovery.auth=mtls): " + message
                            : "closed the connection without an answer: " + message;
            }
        }

        /**
         * Whether the client certificate or the trusted roots can be the reason. They are not when the coordinator
         * cannot be reached or its certificate is for another name.
         */
        private boolean canComeFromTlsFiles() {
            if (step == ConnectStep.TLS) {
                // The JDK reports a wrong name as a bare CertificateException, an untrusted certificate as a subclass.
                Throwable reason = getCause().getCause();
                return reason == null || reason.getClass() != CertificateException.class;
            }
            return step == ConnectStep.UPGRADE;
        }
    }

    /**
     * The TCP socket below TLS. One read of the TLS socket reads from here until a whole record is there, and a handshake
     * until the coordinator's whole answer is. The socket timeout starts anew with every one of these reads, so only a
     * check before each of them keeps a peer that sends single bytes within the deadline.
     * <p>
     * The deadline ends the wait for bytes. What had arrived by then can still be read: a client that was too busy to read
     * it in time must not blame the coordinator. What arrives later cannot, or a peer that never stops sending would hold
     * the lookup.
     */
    private final class CoordinatorSocket extends Socket {
        // How many bytes can still be read after the deadline, -1 before the first read after it.
        private int lateBytes = -1;
        // Null when a read may take as long as the socket timeout allows.
        private volatile Long readDeadlineNanos;

        @Override
        public InputStream getInputStream() throws IOException {
            // skip() and available() stay without the check: the JDK calls them while it closes a TLS socket, and an error
            // there would leave the TCP socket open.
            return new FilterInputStream(super.getInputStream()) {
                @Override
                public int read() throws IOException {
                    limitRead(1);
                    return in.read();
                }

                @Override
                public int read(byte[] dst, int off, int len) throws IOException {
                    return in.read(dst, off, limitRead(len));
                }
            };
        }

        /**
         * @return how many of {@code len} bytes the next read may ask for
         */
        private int limitRead(int len) throws IOException {
            Long deadlineNanos = readDeadlineNanos;
            if (deadlineNanos == null) {
                return len;
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new IOException("interrupted while reading from the coordinator");
            }
            long leftMs = remainingMillis(deadlineNanos);
            if (leftMs > 0L) {
                lateBytes = -1;
                if (leftMs < getSoTimeout()) {
                    setSoTimeout((int) leftMs);
                }
                return len;
            }
            if (lateBytes < 0) {
                lateBytes = super.getInputStream().available();
            }
            if (lateBytes == 0) {
                throw new SocketTimeoutException("Read timed out");
            }
            int allowed = Math.min(len, lateBytes);
            lateBytes -= allowed;
            return allowed;
        }

        private void setReadDeadlineNanos(Long deadlineNanos) {
            this.readDeadlineNanos = deadlineNanos;
            this.lateBytes = -1;
        }
    }

    private static final class DiscoveryWsConnection {
        private final byte[] hdrBuf = new byte[10];
        private final InputStream in;
        private final int maxFrameBytes;
        private final OutputStream out;
        private final SecureRandom rng;
        private final SSLSocket socket;
        private final CoordinatorSocket tcpSocket;
        private final String upgradeAuthorityHeader;
        private ByteArrayOutputStream fragmentBuf;
        private int fragmentCount;
        private boolean frameFin;
        private int frameOpcode;
        private byte[] framePayload;
        private int framePayloadOff;
        private int hdrCount;
        private boolean headerParsed;
        private boolean inFragment;

        private DiscoveryWsConnection(
                CoordinatorSocket tcpSocket,
                SSLSocket socket,
                InputStream in,
                OutputStream out,
                SecureRandom rng,
                int maxFrameBytes,
                String upgradeAuthorityHeader
        ) {
            this.tcpSocket = tcpSocket;
            this.socket = socket;
            this.in = in;
            this.out = out;
            this.rng = rng;
            this.maxFrameBytes = maxFrameBytes;
            this.upgradeAuthorityHeader = upgradeAuthorityHeader;
        }

        private void applyRemainingTimeout(long deadlineNanos) throws IOException {
            long remNanos = deadlineNanos - System.nanoTime();
            if (remNanos <= 0L) {
                throw new SocketTimeoutException("WebSocket frame read timed out");
            }
            if (in.available() > 0) {
                return;
            }
            // Set it every time: a read close to the deadline of its step lowers it.
            socket.setSoTimeout((int) Math.min(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remNanos)), Integer.MAX_VALUE));
        }

        private void closeQuietly() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // ignore
            }
        }

        private WsFrame readFrame(int timeoutMs) throws IOException {
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1, timeoutMs));

            while (true) {
                if (!headerParsed) {
                    while (hdrCount < 2) {
                        applyRemainingTimeout(deadlineNanos);
                        hdrBuf[hdrCount] = (byte) readByte();
                        hdrCount++;
                    }
                    int b0 = hdrBuf[0] & 0xFF;
                    int b1 = hdrBuf[1] & 0xFF;
                    int len7 = b1 & 0x7F;
                    int hdrNeeded = len7 == 126 ? 4 : (len7 == 127 ? 10 : 2);
                    while (hdrCount < hdrNeeded) {
                        applyRemainingTimeout(deadlineNanos);
                        hdrBuf[hdrCount] = (byte) readByte();
                        hdrCount++;
                    }

                    boolean fin = (b0 & 0x80) != 0;
                    int rsv = b0 & 0x70;
                    int opcode = b0 & 0x0F;
                    boolean masked = (b1 & 0x80) != 0;
                    long payloadLen = len7;

                    if (rsv != 0) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "non-zero RSV bits in server WebSocket frame"
                        );
                    }
                    if (masked) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "server-to-client WebSocket frame MUST NOT be masked (RFC 6455 §5.1)"
                        );
                    }
                    if (len7 == 126) {
                        payloadLen = ((hdrBuf[2] & 0xFFL) << 8) | (hdrBuf[3] & 0xFFL);
                    } else if (len7 == 127) {
                        payloadLen = 0L;
                        for (int i = 2; i < 10; i++) {
                            payloadLen = (payloadLen << 8) | (hdrBuf[i] & 0xFFL);
                        }
                        if (payloadLen < 0L) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                    "64-bit WebSocket payload length has MSB set"
                            );
                        }
                    }

                    boolean isControl = (opcode & 0x08) != 0;
                    if (isControl) {
                        if (!fin || payloadLen > 125L) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                    "invalid fragmented or oversized WebSocket control frame"
                            );
                        }
                    } else if (payloadLen > maxFrameBytes) {
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                                "WebSocket frame payload exceeds " + maxFrameBytes + " bytes: " + payloadLen
                        );
                    }

                    frameFin = fin;
                    frameOpcode = opcode;
                    framePayload = new byte[(int) payloadLen];
                    framePayloadOff = 0;
                    headerParsed = true;
                }

                while (framePayloadOff < framePayload.length) {
                    applyRemainingTimeout(deadlineNanos);
                    int n = in.read(framePayload, framePayloadOff, framePayload.length - framePayloadOff);
                    if (n < 0) {
                        throw new EOFException("EOF reading WebSocket frame payload");
                    }
                    framePayloadOff += n;
                }

                boolean fin = frameFin;
                int opcode = frameOpcode;
                byte[] payload = framePayload;
                hdrCount = 0;
                headerParsed = false;
                framePayload = null;
                framePayloadOff = 0;

                switch (opcode) {
                    case OPCODE_PING:
                        return new WsFrame(WsFrame.Kind.PING, payload);
                    case OPCODE_PONG:
                        return new WsFrame(WsFrame.Kind.PONG, payload);
                    case OPCODE_CLOSE:
                        if (payload.length == 1) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                    "malformed 1-byte WebSocket close payload"
                            );
                        }
                        return new WsFrame(WsFrame.Kind.CLOSE, payload);
                    case OPCODE_BINARY:
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "unexpected binary frame on mc/1 JSON discovery WebSocket"
                        );
                    case OPCODE_TEXT:
                        if (inFragment) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                    "interleaved TEXT frame during fragmented message"
                            );
                        }
                        if (fin) {
                            return new WsFrame(WsFrame.Kind.TEXT, payload);
                        }
                        inFragment = true;
                        fragmentCount = 1;
                        fragmentBuf = new ByteArrayOutputStream(Math.min(maxFrameBytes, payload.length * 2 + 64));
                        fragmentBuf.write(payload);
                        break;
                    case OPCODE_CONTINUATION:
                        if (!inFragment) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                    "unexpected CONTINUATION frame without start"
                            );
                        }
                        if (++fragmentCount > MAX_FRAGMENTS_PER_MESSAGE) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                                    "fragmented WebSocket message exceeds " + MAX_FRAGMENTS_PER_MESSAGE + " fragments"
                            );
                        }
                        if (fragmentBuf.size() + payload.length > maxFrameBytes) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                                    "reassembled WebSocket message exceeds " + maxFrameBytes + " bytes"
                            );
                        }
                        fragmentBuf.write(payload);
                        if (fin) {
                            byte[] assembled = fragmentBuf.toByteArray();
                            inFragment = false;
                            fragmentCount = 0;
                            fragmentBuf = null;
                            return new WsFrame(WsFrame.Kind.TEXT, assembled);
                        }
                        break;
                    default:
                        throw new ManagedProtocolException(
                                ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                                "unknown WebSocket opcode: " + opcode
                        );
                }
            }
        }

        private int readByte() throws IOException {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("EOF reading WebSocket frame");
            }
            return b;
        }

        private synchronized void sendFrame(int opcode, byte[] payload) throws IOException {
            int len = payload.length;
            byte[] mask = new byte[4];
            rng.nextBytes(mask);
            int headerLen = 2 + (len <= 125 ? 0 : (len <= 65_535 ? 2 : 8)) + 4;
            byte[] frame = new byte[headerLen + len];
            int pos = 0;
            frame[pos++] = (byte) (0x80 | (opcode & 0x0F));
            if (len <= 125) {
                frame[pos++] = (byte) (0x80 | len);
            } else if (len <= 65_535) {
                frame[pos++] = (byte) (0x80 | 126);
                frame[pos++] = (byte) ((len >> 8) & 0xFF);
                frame[pos++] = (byte) (len & 0xFF);
            } else {
                frame[pos++] = (byte) (0x80 | 127);
                for (int shift = 56; shift >= 0; shift -= 8) {
                    frame[pos++] = (byte) ((((long) len) >> shift) & 0xFF);
                }
            }
            System.arraycopy(mask, 0, frame, pos, 4);
            pos += 4;
            for (int i = 0; i < len; i++) {
                frame[pos + i] = (byte) (payload[i] ^ mask[i & 3]);
            }
            out.write(frame);
            out.flush();
        }

        private void sendCloseQuietly(int closeCode) {
            try {
                byte[] payload = new byte[]{
                        (byte) ((closeCode >> 8) & 0xFF),
                        (byte) (closeCode & 0xFF)
                };
                sendFrame(OPCODE_CLOSE, payload);
            } catch (IOException ignored) {
                // Best-effort RFC 6455 close acknowledgment.
            }
        }

        private void sendPong(byte[] payload) throws IOException {
            sendFrame(OPCODE_PONG, payload);
        }

        private void sendText(String text) throws IOException {
            sendFrame(OPCODE_TEXT, text.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static final class DecodedLookupFrame {
        private final LookupResult result;
        private final Long retryAfterMs;

        private DecodedLookupFrame(LookupResult result, Long retryAfterMs) {
            this.result = result;
            this.retryAfterMs = retryAfterMs;
        }
    }

    private static final class EndpointAttemptState {
        private int attempts;
        private int consecutiveIoFailures;
        private LookupResult failure;
        private Long retryAfterMs;
        private boolean retryable;

        private void recordFailure(LookupResult failure, boolean retryable, Long retryAfterMs) {
            this.failure = failure;
            this.retryable = retryable;
            this.retryAfterMs = retryAfterMs;
            this.consecutiveIoFailures = 0;
        }

        private void recordIoFailure(LookupResult failure, boolean canRetryIo) {
            this.failure = failure;
            this.retryAfterMs = null;
            if (canRetryIo && consecutiveIoFailures < MAX_SINGLE_LB_IO_RETRIES) {
                consecutiveIoFailures++;
                this.retryable = true;
            } else {
                this.retryable = false;
            }
        }

        private boolean shouldAsk() {
            return failure == null || retryable;
        }
    }

    private static final class ErrorReply {
        private final String code;
        private final Long retryAfterMs;

        private ErrorReply(String code, Long retryAfterMs) {
            this.code = code;
            this.retryAfterMs = retryAfterMs;
        }
    }

    private final class LiveWatchHandle implements WatchHandle {
        private final ManagedCursor afterCursor;
        private final long attachDelayMillis;
        private final AtomicReference<Socket> connectingSocket = new AtomicReference<Socket>();
        private final WatchListener listener;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final CoordinatorWatchStateMachine stateMachine;
        private volatile DiscoveryWsConnection activeConn;
        private boolean resnapshotNotified;
        private volatile Thread thread;

        private LiveWatchHandle(ManagedCursor afterCursor, WatchListener listener, long attachDelayMillis) {
            this.afterCursor = afterCursor;
            this.attachDelayMillis = attachDelayMillis;
            this.listener = listener;
            ScopePins pins = scopePins;
            this.stateMachine = new CoordinatorWatchStateMachine(
                    pins.authorityId,
                    pins.cluster,
                    pins.storageNamespace,
                    pins.databaseId,
                    config.staleThresholdMillis()
            );
        }

        @Override
        public void close() {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            try {
                Socket inFlight = connectingSocket.getAndSet(null);
                if (inFlight != null) {
                    try {
                        inFlight.close();
                    } catch (IOException ignored) {
                        // ignore
                    }
                }
                DiscoveryWsConnection conn = activeConn;
                if (conn != null) {
                    conn.closeQuietly();
                }
                Thread t = thread;
                if (t != null && t != Thread.currentThread()) {
                    t.interrupt();
                    // The thread can hang in a name lookup, which a caller of a delayed watch must not wait for.
                    if (attachDelayMillis <= 0L) {
                        try {
                            t.join(2_000L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            } finally {
                activeWatches.remove(this);
            }
        }

        @Override
        public boolean isViewStale() {
            return stateMachine.isViewStale()
                    || stateMachine.isSilenceExceeded(nanoClock.getAsLong())
                    || stateMachine.isViewStale();
        }

        private void start() {
            Thread t = new Thread(this::runLoop, "qdb-managed-discovery-watch");
            t.setDaemon(true);
            this.thread = t;
            t.start();
        }

        private void runLoop() {
            if (attachDelayMillis > 0L) {
                try {
                    Thread.sleep(attachDelayMillis);
                } catch (InterruptedException e) {
                    // close() ended the delay.
                    return;
                }
            }
            long attachTimeoutMs = attachDelayMillis > 0L ? CONNECT_WATCH_ATTACH_TIMEOUT_MILLIS : WATCH_ATTACH_TIMEOUT_MILLIS;
            ManagedCursor resumeCursor = afterCursor;
            int epIdx = 0;
            int endpointRound = 0;
            long backoffMs = 50L;
            int consecutiveGracefulCloses = 0;
            List<CoordinatorDiscoveryConfig.CoordinatorEndpoint> endpoints = config.endpoints();
            final boolean singleEndpoint = endpoints.size() == 1;

            while (running.get() && !closed.get()) {
                CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint = endpoints.get(epIdx);
                int dialStartOffset = endpointRound;
                epIdx++;
                if (epIdx >= endpoints.size()) {
                    epIdx = 0;
                    endpointRound++;
                }
                DiscoveryWsConnection conn = null;
                boolean gracefulClose = false;
                Long retryAfterHint = null;
                boolean suppressPlannedUpgradeCadence = false;
                long preAttachBackoffMs = backoffMs;
                long attachedSinceNanos = 0L;
                boolean attachedThisAttempt = false;
                try {
                    long attachDeadline = nanoClock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(attachTimeoutMs);
                    conn = connectAndUpgrade(endpoint, () -> attachDeadline, connectingSocket, running, null, dialStartOffset);
                    activeConn = conn;
                    if (!running.get() || closed.get()) {
                        break;
                    }
                    String reqId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
                    // When expectedDatabaseId is pinned and resumeCursor is pre-init (databaseId == null),
                    // attach fresh (resume_after=null) so C5 strict cursor-scope validation never rejects
                    // a pinned database_id alongside a null resume_after.database_id.
                    ScopePins pins = scopePins;
                    ManagedCursor effectiveResumeCursor = (resumeCursor != null
                            && pins.databaseId != null
                            && resumeCursor.databaseId() == null)
                            ? null
                            : resumeCursor;
                    conn.sendText(encodeWatchSubscribeRequest(reqId, effectiveResumeCursor, pins));

                    // Wait for initial attach frame (snapshot / resnapshot_required / unavailable / refused).
                    boolean attached = false;
                    while (running.get() && !closed.get() && !attached) {
                        long remainingMs = TimeUnit.NANOSECONDS.toMillis(attachDeadline - nanoClock.getAsLong());
                        if (remainingMs <= 0L) {
                            throw new SocketTimeoutException("timed out waiting for watch attach frame");
                        }
                        long attachSliceCap = (stateMachine.currentCursor() != null && !stateMachine.isViewStale())
                                ? Math.min(1_000L, Math.max(25L, config.staleThresholdMillis() / 4L))
                                : 1_000L;
                        WsFrame frame;
                        try {
                            frame = conn.readFrame((int) Math.min(attachSliceCap, remainingMs));
                        } catch (SocketTimeoutException timeout) {
                            checkStaleness();
                            continue;
                        }
                        if (frame.kind == WsFrame.Kind.PING) {
                            conn.sendPong(frame.bytes);
                            checkStaleness();
                            continue;
                        }
                        if (frame.kind == WsFrame.Kind.PONG) {
                            checkStaleness();
                            continue;
                        }
                        if (frame.kind == WsFrame.Kind.CLOSE) {
                            int closeCode = extractCloseCode(frame.bytes);
                            conn.sendCloseQuietly(closeCode >= 0 ? closeCode : 1000);
                            if (closeCode == CLOSE_GOING_AWAY) {
                                stateMachine.onGracefulReconnect();
                                gracefulClose = true;
                            } else if (stateMachine.currentCursor() != null) {
                                notifyResnapshotOnce("stream_closed");
                            }
                            resumeCursor = null;
                            break;
                        }
                        WatchAttachOutcome attachOutcome = handleAttachFrame(
                                frame.bytes,
                                reqId,
                                effectiveResumeCursor,
                                conn.upgradeAuthorityHeader,
                                singleEndpoint
                        );
                        attached = attachOutcome.attached;
                        if (!attached) {
                            retryAfterHint = attachOutcome.retryAfterMs;
                            suppressPlannedUpgradeCadence = attachOutcome.suppressPlannedUpgrade;
                            // Resnapshot required or unavailable/refused: discard resumeCursor and reconnect.
                            resumeCursor = null;
                            break;
                        }
                        resumeCursor = stateMachine.currentCursor();
                    }
                    if (attached) {
                        // From here on the watch may wait for the next event for as long as it takes.
                        conn.tcpSocket.setReadDeadlineNanos(null);
                        if (consecutiveGracefulCloses == 0) {
                            backoffMs = 50L;
                        }
                        resnapshotNotified = false;
                        attachedSinceNanos = nanoClock.getAsLong();
                        attachedThisAttempt = true;

                        // Stream events with bounded read timeout so staleness is observed promptly.
                        int pollSliceMs = (int) Math.min(500L, Math.max(25L, config.staleThresholdMillis() / 4L));
                        try {
                            while (running.get() && !closed.get()) {
                                if (consecutiveGracefulCloses > 0
                                        && nanoClock.getAsLong() - attachedSinceNanos >= GRACEFUL_RECONNECT_DWELL_NANOS) {
                                    consecutiveGracefulCloses = 0;
                                    backoffMs = 50L;
                                }
                                try {
                                    WsFrame frame = conn.readFrame(pollSliceMs);
                                    if (frame.kind == WsFrame.Kind.PING) {
                                        // Transport Ping/Pong NEVER refreshes discovery staleness.
                                        conn.sendPong(frame.bytes);
                                        checkStaleness();
                                        continue;
                                    }
                                    if (frame.kind == WsFrame.Kind.PONG) {
                                        checkStaleness();
                                        continue;
                                    }
                                    if (frame.kind == WsFrame.Kind.CLOSE) {
                                        int closeCode = extractCloseCode(frame.bytes);
                                        conn.sendCloseQuietly(closeCode >= 0 ? closeCode : 1000);
                                        if (closeCode == CLOSE_GOING_AWAY) {
                                            if (nanoClock.getAsLong() - attachedSinceNanos >= GRACEFUL_RECONNECT_DWELL_NANOS) {
                                                consecutiveGracefulCloses = 0;
                                                backoffMs = 50L;
                                            }
                                            stateMachine.onGracefulReconnect();
                                            gracefulClose = true;
                                        } else {
                                            notifyResnapshotOnce("stream_closed");
                                        }
                                        resumeCursor = null;
                                        break;
                                    }
                                    WatchStreamOutcome streamOutcome = handleStreamFrame(
                                            frame.bytes,
                                            conn.upgradeAuthorityHeader,
                                            singleEndpoint
                                    );
                                    if (!streamOutcome.keepStreaming) {
                                        if (streamOutcome.suppressPlannedUpgrade
                                                && nanoClock.getAsLong() - attachedSinceNanos < GRACEFUL_RECONNECT_DWELL_NANOS) {
                                            backoffMs = Math.max(backoffMs, preAttachBackoffMs);
                                        }
                                        retryAfterHint = streamOutcome.retryAfterMs;
                                        suppressPlannedUpgradeCadence = streamOutcome.suppressPlannedUpgrade;
                                        resumeCursor = null;
                                        break;
                                    }
                                    if (streamOutcome.deliveredNewEvent) {
                                        consecutiveGracefulCloses = 0;
                                        backoffMs = 50L;
                                        preAttachBackoffMs = 50L;
                                    }
                                    resumeCursor = stateMachine.currentCursor();
                                } catch (SocketTimeoutException timeout) {
                                    checkStaleness();
                                }
                            }
                        } finally {
                            if (consecutiveGracefulCloses > 0
                                    && nanoClock.getAsLong() - attachedSinceNanos >= GRACEFUL_RECONNECT_DWELL_NANOS) {
                                consecutiveGracefulCloses = 0;
                                backoffMs = 50L;
                            }
                        }
                    }
                } catch (UpgradeRefusedException e) {
                    if (running.get() && !closed.get()) {
                        LOG.debug("managed discovery watch refused by {}: {}", endpoint, e.getMessage());
                        checkStaleness();
                        if (stateMachine.currentCursor() != null) {
                            notifyResnapshotOnce("watch_disconnected");
                        }
                        if (isDefinitiveUpgradeRefusalStatus(e.status)
                                || e.status == 429
                                || isBusyReason(e.errorCode)
                                || (!singleEndpoint && e.retryAfterMs != null && e.retryAfterMs.longValue() > 0L)) {
                            suppressPlannedUpgradeCadence = true;
                        }
                        if (singleEndpoint && isSingleLbRetryableUpgrade(e.status, e.errorCode)) {
                            retryAfterHint = e.retryAfterMs;
                        }
                        resumeCursor = null;
                    }
                } catch (Exception e) {
                    if (running.get() && !closed.get()) {
                        LOG.debug("managed discovery watch disconnected from {}: {}", endpoint, e.getMessage());
                        checkStaleness();
                        if (e instanceof ManagedProtocolException) {
                            suppressPlannedUpgradeCadence = true;
                            if (attachedThisAttempt
                                    && nanoClock.getAsLong() - attachedSinceNanos < GRACEFUL_RECONNECT_DWELL_NANOS) {
                                backoffMs = Math.max(backoffMs, preAttachBackoffMs);
                            }
                        }
                        if (stateMachine.currentCursor() != null) {
                            notifyResnapshotOnce(
                                    e instanceof ManagedProtocolException ? "protocol_error" : "watch_disconnected"
                            );
                        }
                        resumeCursor = null;
                    }
                } finally {
                    activeConn = null;
                    if (conn != null) {
                        conn.closeQuietly();
                    }
                }
                if (running.get() && !closed.get()) {
                    checkStaleness();
                    if (!running.get() || closed.get()) {
                        break;
                    }
                    long sleepMs;
                    boolean inPlannedUpgradeWindow = !suppressPlannedUpgradeCadence
                            && stateMachine.isWithinPlannedUpgradeWindow(nanoClock.getAsLong());
                    if (gracefulClose) {
                        consecutiveGracefulCloses++;
                        if (consecutiveGracefulCloses == 1) {
                            // First graceful 1001 Going Away: reconnect promptly with tiny jitter to
                            // spread simultaneous voter-drain reconnects across the LB.
                            sleepMs = 1L + ThreadLocalRandom.current().nextLong(20L);
                        } else if (inPlannedUpgradeWindow) {
                            sleepMs = CoordinatorWatchStateMachine.plannedUpgradeReconnectDelayMillis();
                            backoffMs = 50L;
                        } else {
                            sleepMs = backoffMs;
                            backoffMs = Math.min(backoffMs * 2L, 2_000L);
                        }
                    } else if (inPlannedUpgradeWindow) {
                        long plannedSleepMs = CoordinatorWatchStateMachine.plannedUpgradeReconnectDelayMillis();
                        sleepMs = retryAfterHint != null
                                ? Math.max(plannedSleepMs, computeWatchRetryAfterPauseMillis(retryAfterHint.longValue()))
                                : plannedSleepMs;
                        backoffMs = 50L;
                    } else if (retryAfterHint != null) {
                        sleepMs = Math.max(backoffMs, computeWatchRetryAfterPauseMillis(retryAfterHint.longValue()));
                        backoffMs = Math.min(backoffMs * 2L, 2_000L);
                    } else {
                        sleepMs = backoffMs;
                        backoffMs = Math.min(backoffMs * 2L, 2_000L);
                    }
                    try {
                        Thread.sleep(sleepMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    if (running.get() && !closed.get()) {
                        checkStaleness();
                    }
                }
            }
        }

        private void checkStaleness() {
            checkStaleness(nanoClock.getAsLong());
        }

        private void checkStaleness(long nowNanos) {
            if (!running.get() || closed.get()) {
                return;
            }
            if (stateMachine.checkSilence(nowNanos)) {
                try {
                    listener.onViewStale(stateMachine.silenceMillis(nowNanos));
                } catch (RuntimeException e) {
                    LOG.warn("managed discovery watch listener onViewStale failed: {}", e.getMessage());
                }
            }
        }

        private WatchAttachOutcome handleAttachFrame(
                byte[] bytes,
                String expectedRequestId,
                ManagedCursor attachResumeCursor,
                String upgradeAuthorityHeader,
                boolean singleEndpoint
        ) {
            Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
            if (!obj.containsKey("format") && "resnapshot_required".equals(obj.get("kind"))) {
                StrictMc1Json.requireExactKeys(obj, "WatchFrame.ResnapshotRequired", "kind", "reason");
                String reason = requireCode(obj, "reason", "WatchFrame.ResnapshotRequired");
                notifyResnapshotOnce(reason);
                return WatchAttachOutcome.failed(null);
            }
            validateMc1Format(obj);
            if (obj.containsKey("error")) {
                ErrorReply err = decodeErrorReply(obj, expectedRequestId);
                notifyResnapshotOnce(err.code);
                boolean suppress = isBusyReason(err.code)
                        || (!singleEndpoint && err.retryAfterMs != null && err.retryAfterMs.longValue() > 0L)
                        || !isWatchRetryableErrorCode(err.code);
                return WatchAttachOutcome.failed(
                        singleEndpoint && isWatchRetryableErrorCode(err.code) ? err.retryAfterMs : null,
                        suppress
                );
            }
            if (obj.containsKey("outcome")) {
                DecodedLookupFrame decoded = decodeLookupResponse(obj, expectedRequestId, upgradeAuthorityHeader);
                LookupResult reply = decoded.result;
                if (reply.outcome() == LookupResult.Outcome.OK) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "unexpected ok lookup reply outcome on watch attach"
                    );
                }
                notifyResnapshotOnce(reply.reason());
                boolean suppress = reply.outcome() == LookupResult.Outcome.REFUSED
                        || isBusyReason(reply.reason())
                        || (!singleEndpoint && decoded.retryAfterMs != null && decoded.retryAfterMs.longValue() > 0L);
                return WatchAttachOutcome.failed(
                        singleEndpoint && isWatchRetryableErrorCode(reply.reason()) ? decoded.retryAfterMs : null,
                        suppress
                );
            }
            StrictMc1Json.requireExactKeys(
                    obj,
                    "DiscoveryWatchSnapshotFrame",
                    "format",
                    "request_id",
                    "kind",
                    "cursor",
                    "projection"
            );
            String reqId = StrictMc1Json.requireString(obj, "request_id", "DiscoveryWatchSnapshotFrame");
            if (!expectedRequestId.equals(reqId)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.REQUEST_ID_MISMATCH,
                        "watch snapshot request_id mismatch"
                );
            }
            String kind = StrictMc1Json.requireString(obj, "kind", "DiscoveryWatchSnapshotFrame");
            if (!"snapshot".equals(kind)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "expected kind='snapshot', got: " + StrictMc1Json.codeOrLength(kind)
                );
            }
            ManagedCursor cursor = ManagedCursor.fromJsonMap(
                    StrictMc1Json.requireObject(obj, "cursor", "DiscoveryWatchSnapshotFrame")
            );
            DiscoverySnapshot snapshot = DiscoverySnapshot.fromJsonMap(
                    StrictMc1Json.requireObject(obj, "projection", "DiscoveryWatchSnapshotFrame")
            );
            if (upgradeAuthorityHeader != null && !upgradeAuthorityHeader.equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "X-QuestDB-Authority header does not match watch snapshot cursor authority_id"
                );
            }
            final boolean shouldDeliver;
            final boolean enteredPlannedUpgrade;
            final boolean restoredAfterPlannedUpgrade;
            synchronized (scopePinLock) {
                validateCoherenceLocked(cursor, snapshot, false);
                long now = nanoClock.getAsLong();
                if (attachResumeCursor != null && !attachResumeCursor.equals(cursor)) {
                    stateMachine.prepareResume(attachResumeCursor, now);
                    stateMachine.validateResumeAttachSnapshot(cursor, snapshot);
                    validateCoherenceLocked(cursor, snapshot, true);
                    shouldDeliver = false;
                    enteredPlannedUpgrade = false;
                    restoredAfterPlannedUpgrade = false;
                } else {
                    boolean wasPlanned = stateMachine.isPlannedUpgradeActive();
                    boolean wasWindow = stateMachine.isPlannedUpgradeWindowActive();
                    stateMachine.onSnapshot(cursor, snapshot, now);
                    validateCoherenceLocked(cursor, snapshot, true);
                    shouldDeliver = true;
                    boolean nowPlanned = stateMachine.isPlannedUpgradeActive();
                    enteredPlannedUpgrade = !(wasPlanned || wasWindow) && nowPlanned;
                    restoredAfterPlannedUpgrade = (wasPlanned || wasWindow) && !nowPlanned && snapshot.primary().isActive();
                }
            }
            if (enteredPlannedUpgrade) {
                LOG.info(
                        "managed discovery watch observed planned primary upgrade in progress (reason={}); keeping watch active",
                        PrimaryProjection.REASON_PLANNED_UPGRADE
                );
            } else if (restoredAfterPlannedUpgrade) {
                LOG.info("managed discovery watch observed active primary restored after planned upgrade");
            }
            if (shouldDeliver) {
                listener.onProjection(cursor, snapshot);
            }
            return WatchAttachOutcome.ATTACHED;
        }

        private WatchStreamOutcome handleStreamFrame(byte[] bytes, String upgradeAuthorityHeader, boolean singleEndpoint) {
            Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
            if (obj.containsKey("error")) {
                validateMc1Format(obj);
                ErrorReply err = decodeErrorReply(obj, null);
                notifyResnapshotOnce(err.code);
                boolean suppress = isBusyReason(err.code)
                        || (!singleEndpoint && err.retryAfterMs != null && err.retryAfterMs.longValue() > 0L)
                        || !isWatchRetryableErrorCode(err.code);
                return WatchStreamOutcome.stop(
                        singleEndpoint && isWatchRetryableErrorCode(err.code) ? err.retryAfterMs : null,
                        suppress
                );
            }
            String kind = StrictMc1Json.requireString(obj, "kind", "WatchFrame");
            if ("resnapshot_required".equals(kind)) {
                StrictMc1Json.requireExactKeys(obj, "WatchFrame.ResnapshotRequired", "kind", "reason");
                String reason = requireCode(obj, "reason", "WatchFrame.ResnapshotRequired");
                notifyResnapshotOnce(reason);
                return WatchStreamOutcome.stop(null);
            }
            if ("event".equals(kind)) {
                StrictMc1Json.requireExactKeys(
                        obj,
                        "WatchFrame.Event",
                        "kind",
                        "stream_id",
                        "previous_cursor",
                        "cursor",
                        "payload"
                );
                String streamId = StrictMc1Json.requireString(obj, "stream_id", "WatchFrame.Event");
                ManagedCursor prev = ManagedCursor.fromJsonMap(
                        StrictMc1Json.requireObject(obj, "previous_cursor", "WatchFrame.Event")
                );
                ManagedCursor cursor = ManagedCursor.fromJsonMap(
                        StrictMc1Json.requireObject(obj, "cursor", "WatchFrame.Event")
                );
                DiscoverySnapshot snapshot = DiscoverySnapshot.fromJsonMap(
                        StrictMc1Json.requireObject(obj, "payload", "WatchFrame.Event")
                );
                if (upgradeAuthorityHeader != null && !upgradeAuthorityHeader.equals(cursor.authorityId())) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                            "X-QuestDB-Authority header does not match watch event cursor authority_id"
                    );
                }
                final CoordinatorWatchStateMachine.EventAction action;
                final boolean enteredPlannedUpgrade;
                final boolean restoredAfterPlannedUpgrade;
                final long now = nanoClock.getAsLong();
                synchronized (scopePinLock) {
                    validateCoherenceLocked(cursor, snapshot, false);
                    boolean wasPlanned = stateMachine.isPlannedUpgradeActive();
                    boolean wasWindow = stateMachine.isPlannedUpgradeWindowActive();
                    action = stateMachine.onEvent(streamId, prev, cursor, snapshot, now);
                    if (action == CoordinatorWatchStateMachine.EventAction.DELIVERED
                            || action == CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE) {
                        validateCoherenceLocked(cursor, snapshot, true);
                    }
                    boolean nowPlanned = stateMachine.isPlannedUpgradeActive();
                    enteredPlannedUpgrade = action == CoordinatorWatchStateMachine.EventAction.DELIVERED
                            && !(wasPlanned || wasWindow) && nowPlanned;
                    restoredAfterPlannedUpgrade = action == CoordinatorWatchStateMachine.EventAction.DELIVERED
                            && (wasPlanned || wasWindow) && !nowPlanned && snapshot.primary().isActive();
                }
                if (enteredPlannedUpgrade) {
                    LOG.info(
                            "managed discovery watch observed planned primary upgrade in progress (reason={}); keeping watch active",
                            PrimaryProjection.REASON_PLANNED_UPGRADE
                    );
                } else if (restoredAfterPlannedUpgrade) {
                    LOG.info("managed discovery watch observed active primary restored after planned upgrade");
                }
                if (action == CoordinatorWatchStateMachine.EventAction.DELIVERED) {
                    listener.onProjection(cursor, snapshot);
                    return WatchStreamOutcome.DELIVERED;
                }
                if (action == CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE) {
                    checkStaleness(now);
                    return WatchStreamOutcome.IGNORED_DUPLICATE;
                }
                notifyResnapshotOnce("stream_continuity_broken", now);
                return WatchStreamOutcome.stop(null);
            }
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "unknown WatchFrame kind: " + StrictMc1Json.codeOrLength(kind)
            );
        }

        private void notifyResnapshotOnce(String reason) {
            notifyResnapshotOnce(reason, nanoClock.getAsLong());
        }

        private void notifyResnapshotOnce(String reason, long nowNanos) {
            checkStaleness(nowNanos);
            stateMachine.onResnapshotRequired();
            if (!resnapshotNotified && running.get() && !closed.get()) {
                resnapshotNotified = true;
                listener.onResnapshotRequired(reason);
            }
        }
    }

    private static final class LookupAbortHandle {
        private volatile boolean aborted;

        synchronized void abort() {
            aborted = true;
            notifyAll();
        }

        synchronized void awaitPause(long millis) throws InterruptedException {
            if (aborted || millis <= 0L) {
                return;
            }
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            long remainingMs = millis;
            while (!aborted && remainingMs > 0L) {
                wait(remainingMs);
                long remNanos = deadlineNanos - System.nanoTime();
                if (remNanos <= 0L) {
                    break;
                }
                remainingMs = (remNanos + 999_999L) / 1_000_000L;
            }
        }

        boolean isAborted() {
            return aborted;
        }
    }

    private static final class ScopePins {
        final String authorityId;
        final String cluster;
        final String databaseId;
        final String storageNamespace;

        private ScopePins(String authorityId, String cluster, String storageNamespace, String databaseId) {
            this.authorityId = authorityId;
            this.cluster = cluster;
            this.storageNamespace = storageNamespace;
            this.databaseId = databaseId;
        }
    }

    private static final class ParsedUpgradeHeaders {
        private final String authorityHeader;
        private final int contentLength;
        private final Long retryAfterHeaderMs;
        private final int status;

        private ParsedUpgradeHeaders(int status, int contentLength, String authorityHeader, Long retryAfterHeaderMs) {
            this.status = status;
            this.contentLength = contentLength;
            this.authorityHeader = authorityHeader;
            this.retryAfterHeaderMs = retryAfterHeaderMs;
        }
    }

    private static final class UpgradeRefusedException extends IOException {
        private final String errorCode;
        private final Long retryAfterMs;
        private final int status;

        private UpgradeRefusedException(int status, String errorCode, Long retryAfterMs) {
            super("HTTP upgrade refused with status " + status + (errorCode != null ? " (" + errorCode + ')' : ""));
            this.status = status;
            this.errorCode = errorCode;
            this.retryAfterMs = retryAfterMs;
        }
    }

    private static final class WatchAttachOutcome {
        private static final WatchAttachOutcome ATTACHED = new WatchAttachOutcome(true, null, false);
        private final boolean attached;
        private final Long retryAfterMs;
        private final boolean suppressPlannedUpgrade;

        private WatchAttachOutcome(boolean attached, Long retryAfterMs, boolean suppressPlannedUpgrade) {
            this.attached = attached;
            this.retryAfterMs = retryAfterMs;
            this.suppressPlannedUpgrade = suppressPlannedUpgrade;
        }

        private static WatchAttachOutcome failed(Long retryAfterMs) {
            return new WatchAttachOutcome(false, retryAfterMs, false);
        }

        private static WatchAttachOutcome failed(Long retryAfterMs, boolean suppressPlannedUpgrade) {
            return new WatchAttachOutcome(false, retryAfterMs, suppressPlannedUpgrade);
        }
    }

    private static final class WatchStreamOutcome {
        private static final WatchStreamOutcome DELIVERED = new WatchStreamOutcome(true, true, null, false);
        private static final WatchStreamOutcome IGNORED_DUPLICATE = new WatchStreamOutcome(true, false, null, false);
        private final boolean deliveredNewEvent;
        private final boolean keepStreaming;
        private final Long retryAfterMs;
        private final boolean suppressPlannedUpgrade;

        private WatchStreamOutcome(
                boolean keepStreaming,
                boolean deliveredNewEvent,
                Long retryAfterMs,
                boolean suppressPlannedUpgrade
        ) {
            this.keepStreaming = keepStreaming;
            this.deliveredNewEvent = deliveredNewEvent;
            this.retryAfterMs = retryAfterMs;
            this.suppressPlannedUpgrade = suppressPlannedUpgrade;
        }

        private static WatchStreamOutcome stop(Long retryAfterMs) {
            return new WatchStreamOutcome(false, false, retryAfterMs, false);
        }

        private static WatchStreamOutcome stop(Long retryAfterMs, boolean suppressPlannedUpgrade) {
            return new WatchStreamOutcome(false, false, retryAfterMs, suppressPlannedUpgrade);
        }
    }

    private static final class WsFrame {
        private final byte[] bytes;
        private final Kind kind;

        private WsFrame(Kind kind, byte[] bytes) {
            this.kind = kind;
            this.bytes = bytes;
        }

        private enum Kind {
            CLOSE,
            PING,
            PONG,
            TEXT
        }
    }
}
