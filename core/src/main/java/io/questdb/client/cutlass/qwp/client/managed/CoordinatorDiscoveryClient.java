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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Production mTLS RFC 6455 WebSocket discovery client speaking the {@code mc/1}
 * {@code WSS /v1/discovery} protocol directly to configured coordinator origins (C3 / C5).
 *
 * <p>Security and liveness invariants ({@code D-33}–{@code D-36}, {@code A5}):
 * <ul>
 *   <li>Connects ONLY to configured {@code wss://} coordinator endpoints with mutual TLS,
 *       explicit server SAN verification, zero HTTP 3xx redirect following, and 16 KiB HTTP
 *       header / JSON frame caps.</li>
 *   <li>{@link #lookupFresh(long)} ALWAYS queries the coordinator quorum within the supplied
 *       deadline and NEVER returns a cached binding when quorum is unavailable.</li>
 *   <li>{@link #watch(ManagedCursor, WatchListener)} validates snapshot/event cursor monotonicity,
 *       rejects regressions and scope mismatches, detects {@code stream_id} restarts and broken
 *       predecessor chains, handles {@code ResnapshotRequired}, and marks diagnostic staleness
 *       after {@link CoordinatorDiscoveryConfig#staleThresholdMillis()} (default 30s) without a
 *       committed discovery event (WS Ping/Pong heartbeats never refresh staleness).</li>
 * </ul>
 */
public final class CoordinatorDiscoveryClient implements ManagedDiscoveryClient {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorDiscoveryClient.class);
    private static final int OPCODE_BINARY = 0x2;
    private static final int OPCODE_CLOSE = 0x8;
    private static final int OPCODE_CONTINUATION = 0x0;
    private static final int OPCODE_PING = 0x9;
    private static final int OPCODE_PONG = 0xA;
    private static final int OPCODE_TEXT = 0x1;
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final CoordinatorDiscoveryConfig config;
    private final SecureRandom rng = new SecureRandom();
    private final SSLSocketFactory socketFactory;

    public CoordinatorDiscoveryClient(CoordinatorDiscoveryConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        this.config = config;
        this.socketFactory = config.sslContext().getSocketFactory();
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

    public CoordinatorDiscoveryConfig config() {
        return config;
    }

    public String resolvedIdentity() {
        return config.clientIdentity();
    }

    @Override
    public void close() {
        closed.set(true);
    }

    @Override
    public LookupResult lookupFresh(long timeoutMs) {
        if (closed.get()) {
            return LookupResult.unavailable("client_closed");
        }
        long effectiveTimeoutMs = Math.max(1L, timeoutMs);
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(effectiveTimeoutMs);
        List<CoordinatorDiscoveryConfig.CoordinatorEndpoint> endpoints = config.endpoints();
        String lastUnavailableReason = "authority_unavailable";

        for (int i = 0, n = endpoints.size(); i < n; i++) {
            long remainingMs = remainingMillis(deadlineNanos);
            if (remainingMs <= 0L) {
                return LookupResult.unavailable("request_timeout");
            }
            // Slice remaining budget fairly across remaining endpoints so a dead voter
            // cannot consume the entire lookup budget before healthy peers are tried.
            int remainingEndpoints = n - i;
            long sliceMs = Math.max(1L, remainingMs / remainingEndpoints);
            long attemptDeadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sliceMs);

            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint = endpoints.get(i);
            DiscoveryWsConnection conn = null;
            try {
                conn = connectAndUpgrade(endpoint, attemptDeadlineNanos);
                String requestId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
                String requestJson = encodeLookupRequest(requestId);
                conn.sendText(requestJson);

                while (true) {
                    long readLeftMs = remainingMillis(attemptDeadlineNanos);
                    if (readLeftMs <= 0L) {
                        lastUnavailableReason = "request_timeout";
                        break;
                    }
                    WsFrame frame = conn.readFrame((int) Math.min(readLeftMs, Integer.MAX_VALUE));
                    if (frame.kind == WsFrame.Kind.PING) {
                        conn.sendPong(frame.bytes);
                        continue;
                    }
                    if (frame.kind == WsFrame.Kind.PONG) {
                        continue;
                    }
                    if (frame.kind == WsFrame.Kind.CLOSE) {
                        lastUnavailableReason = "authority_unavailable";
                        break;
                    }
                    LookupResult result = decodeLookupResponse(frame.bytes, requestId);
                    if (result.outcome() == LookupResult.Outcome.UNAVAILABLE) {
                        lastUnavailableReason = result.reason();
                        break;
                    }
                    return result;
                }
            } catch (UpgradeRefusedException e) {
                if (e.status == 401 || e.status == 403) {
                    return LookupResult.refused(
                            e.errorCode != null ? e.errorCode : (e.status == 401 ? "unauthenticated" : "not_authorized"),
                            e.getMessage()
                    );
                }
                lastUnavailableReason = e.errorCode != null ? e.errorCode : "authority_unavailable";
            } catch (ManagedProtocolException e) {
                if (e.getKind() == ManagedProtocolException.Kind.REDIRECT_REFUSED) {
                    return LookupResult.refused("not_authorized", e.getMessage());
                }
                LOG.warn("managed discovery protocol violation from {}: {}", endpoint, e.getMessage());
                lastUnavailableReason = "authority_unavailable";
            } catch (SocketTimeoutException e) {
                lastUnavailableReason = "request_timeout";
            } catch (IOException e) {
                LOG.debug("managed discovery transport error from {}: {}", endpoint, e.getMessage());
                lastUnavailableReason = "authority_unavailable";
            } finally {
                if (conn != null) {
                    conn.closeQuietly();
                }
            }
        }
        return LookupResult.unavailable(lastUnavailableReason);
    }

    @Override
    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null");
        }
        if (closed.get()) {
            throw new IllegalStateException("CoordinatorDiscoveryClient is closed");
        }
        if (afterCursor != null) {
            afterCursor.validateScope(config.scope(), config.expectedDatabaseId());
        }
        LiveWatchHandle handle = new LiveWatchHandle(afterCursor, listener);
        handle.start();
        return handle;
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
        String target = expectedSan.toLowerCase(Locale.ROOT);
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
                    if (type == 2 && matchesSan(target, val, true)) {
                        return;
                    }
                    if (type == 7 && matchesIpSan(target, val)) {
                        return;
                    }
                }
            }
        } catch (CertificateParsingException e) {
            throw new IOException("failed to parse server certificate SANs", e);
        }
        throw new IOException("server certificate SAN did not match expected identity '" + expectedSan + '\'');
    }

    private static boolean isIpLiteral(String host) {
        if (host == null || host.isEmpty()) {
            return false;
        }
        if (host.indexOf(':') >= 0) {
            return true; // IPv6 literal
        }
        for (int i = 0, n = host.length(); i < n; i++) {
            char c = host.charAt(i);
            if ((c < '0' || c > '9') && c != '.') {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesIpSan(String target, String san) {
        String cleanTarget = (target.startsWith("[") && target.endsWith("]") && target.length() > 2)
                ? target.substring(1, target.length() - 1)
                : target;
        if (cleanTarget.equals(san)) {
            return true;
        }
        if (!isIpLiteral(cleanTarget)) {
            return false;
        }
        try {
            byte[] a = java.net.InetAddress.getByName(cleanTarget).getAddress();
            byte[] b = java.net.InetAddress.getByName(san).getAddress();
            return java.util.Arrays.equals(a, b);
        } catch (IOException e) {
            return false;
        }
    }

    private static boolean matchesSan(String target, String san, boolean allowWildcard) {
        if (target.equals(san)) {
            return true;
        }
        if (allowWildcard && san.startsWith("*.")) {
            String suffix = san.substring(1); // ".example.com"
            int firstDot = target.indexOf('.');
            return firstDot > 0 && target.substring(firstDot).equals(suffix);
        }
        return false;
    }

    private static long remainingMillis(long deadlineNanos) {
        long remNanos = deadlineNanos - System.nanoTime();
        if (remNanos <= 0L) {
            return 0L;
        }
        return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remNanos));
    }

    private DiscoveryWsConnection connectAndUpgrade(
            CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint,
            long deadlineNanos
    ) throws IOException {
        long remainingMs = remainingMillis(deadlineNanos);
        if (remainingMs <= 0L) {
            throw new SocketTimeoutException("discovery connect timed out before dial");
        }
        SSLSocket socket = (SSLSocket) socketFactory.createSocket();
        try {
            socket.setTcpNoDelay(true);
            socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()), (int) Math.min(remainingMs, Integer.MAX_VALUE));
            long hsLeftMs = remainingMillis(deadlineNanos);
            if (hsLeftMs <= 0L) {
                throw new SocketTimeoutException("discovery TLS handshake budget exhausted");
            }
            socket.setSoTimeout((int) Math.min(hsLeftMs, Integer.MAX_VALUE));
            SSLParameters params = socket.getSSLParameters();
            if (endpoint.expectedTlsSan().equalsIgnoreCase(endpoint.host())) {
                params.setEndpointIdentificationAlgorithm("HTTPS");
            }
            if (!isIpLiteral(endpoint.expectedTlsSan())) {
                params.setServerNames(java.util.Collections.singletonList(new javax.net.ssl.SNIHostName(endpoint.expectedTlsSan())));
            }
            socket.setSSLParameters(params);
            socket.startHandshake();
            verifyServerSan(socket.getSession(), endpoint.expectedTlsSan());

            byte[] keyRaw = new byte[16];
            rng.nextBytes(keyRaw);
            String secKey = Base64.getEncoder().encodeToString(keyRaw);
            String expectedAccept = computeWebSocketAccept(secKey);
            String reqId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
            String expectedAuthority = config.scope().authorityId();

            StringBuilder req = new StringBuilder(384);
            req.append("GET ").append(endpoint.path()).append(" HTTP/1.1\r\n")
                    .append("Host: ").append(endpoint.hostHeader()).append("\r\n")
                    .append("Upgrade: websocket\r\n")
                    .append("Connection: Upgrade\r\n")
                    .append("Sec-WebSocket-Key: ").append(secKey).append("\r\n")
                    .append("Sec-WebSocket-Version: 13\r\n")
                    .append("X-QuestDB-Authority: ").append(expectedAuthority).append("\r\n");
            if (config.clientIdentity() != null) {
                req.append("X-QuestDB-Identity: ").append(config.clientIdentity()).append("\r\n");
            }
            req.append("X-Request-ID: ").append(reqId).append("\r\n\r\n");

            OutputStream out = socket.getOutputStream();
            out.write(req.toString().getBytes(StandardCharsets.US_ASCII));
            out.flush();

            BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 8192);
            long upgradeLeftMs = remainingMillis(deadlineNanos);
            if (upgradeLeftMs <= 0L) {
                throw new SocketTimeoutException("discovery HTTP upgrade timed out");
            }
            socket.setSoTimeout((int) Math.min(upgradeLeftMs, Integer.MAX_VALUE));
            byte[] headerBytes = readHttpHeaderBytes(in, config.maxHttpHeaderBytes());
            ParsedUpgradeHeaders parsed = parseUpgradeResponseHeaders(headerBytes, expectedAccept, expectedAuthority);

            if (parsed.status >= 300 && parsed.status <= 399) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.REDIRECT_REFUSED,
                        "coordinator discovery endpoint attempted HTTP redirect (" + parsed.status + ')'
                );
            }
            if (parsed.status != 101) {
                String errorCode = readOptionalErrorCode(in, parsed.contentLength, config.maxFrameBytes());
                throw new UpgradeRefusedException(parsed.status, errorCode);
            }
            return new DiscoveryWsConnection(socket, in, out, rng, config.maxFrameBytes());
        } catch (IOException | RuntimeException e) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // ignore
            }
            throw e;
        }
    }

    private LookupResult decodeLookupResponse(byte[] bytes, String expectedRequestId) {
        Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
        validateMc1Format(obj);
        if (obj.containsKey("error")) {
            ErrorReply err = decodeErrorReply(obj, expectedRequestId);
            if ("authority_unavailable".equals(err.code)) {
                return LookupResult.unavailable(err.code);
            }
            return LookupResult.refused(err.code, err.code);
        }
        StrictMc1Json.requireExactKeys(
                obj,
                "DiscoveryLookupReply",
                "format",
                "request_id",
                "outcome",
                "cursor",
                "binding",
                "reason"
        );
        String reqId = StrictMc1Json.requireString(obj, "request_id", "DiscoveryLookupReply");
        if (!expectedRequestId.equals(reqId)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.REQUEST_ID_MISMATCH,
                    "lookup reply request_id mismatch: expected " + expectedRequestId + ", got " + reqId
            );
        }
        String outcome = StrictMc1Json.requireString(obj, "outcome", "DiscoveryLookupReply");
        String reason = StrictMc1Json.requireString(obj, "reason", "DiscoveryLookupReply");
        Object cursorVal = obj.get("cursor");
        Object bindingVal = obj.get("binding");

        if ("active".equals(outcome)) {
            if (!(cursorVal instanceof Map) || !(bindingVal instanceof Map)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "active lookup reply requires non-null cursor and binding"
                );
            }
            @SuppressWarnings("unchecked")
            ManagedCursor cursor = ManagedCursor.fromJsonMap((Map<String, Object>) cursorVal);
            @SuppressWarnings("unchecked")
            ManagedBinding binding = ManagedBinding.fromJsonMap((Map<String, Object>) bindingVal);
            validateActiveCoherence(cursor, binding);
            return LookupResult.active(binding, cursor);
        }
        if ("no_active".equals(outcome)) {
            if (!(cursorVal instanceof Map) || bindingVal != null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "no_active lookup reply requires non-null cursor and null binding"
                );
            }
            @SuppressWarnings("unchecked")
            ManagedCursor cursor = ManagedCursor.fromJsonMap((Map<String, Object>) cursorVal);
            cursor.validateScope(config.scope(), config.expectedDatabaseId());
            return LookupResult.noActive(reason, cursor);
        }
        if ("unavailable".equals(outcome)) {
            if (cursorVal != null || bindingVal != null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "unavailable lookup reply MUST carry null cursor and null binding"
                );
            }
            return LookupResult.unavailable(reason);
        }
        if ("refused".equals(outcome)) {
            if (cursorVal != null || bindingVal != null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "refused lookup reply MUST carry null cursor and null binding"
                );
            }
            return LookupResult.refused(mapReasonToErrorCode(reason), reason);
        }
        throw new ManagedProtocolException(
                ManagedProtocolException.Kind.INVALID_JSON,
                "unknown lookup outcome: " + outcome
        );
    }

    private WatchProjection decodeProjection(Map<String, Object> obj) {
        String outcome = StrictMc1Json.requireString(obj, "outcome", "DiscoveryProjection");
        if ("active".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "DiscoveryProjection.Active", "outcome", "binding");
            ManagedBinding binding = ManagedBinding.fromJsonMap(
                    StrictMc1Json.requireObject(obj, "binding", "DiscoveryProjection.Active")
            );
            return WatchProjection.active(binding);
        }
        if ("no_active".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "DiscoveryProjection.NoActive", "outcome", "reason");
            return WatchProjection.noActive(StrictMc1Json.requireString(obj, "reason", "DiscoveryProjection.NoActive"));
        }
        if ("binding_refused".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "DiscoveryProjection.BindingRefused", "outcome", "reason");
            return WatchProjection.bindingRefused(StrictMc1Json.requireString(obj, "reason", "DiscoveryProjection.BindingRefused"));
        }
        throw new ManagedProtocolException(
                ManagedProtocolException.Kind.INVALID_JSON,
                "unknown DiscoveryProjection outcome: " + outcome
        );
    }

    private String encodeLookupRequest(String requestId) {
        Map<String, Object> payload = new LinkedHashMap<String, Object>(2);
        payload.put("database_id", config.expectedDatabaseId());
        payload.put("scope", config.scope().toJsonMap());
        return encodeEnvelope(requestId, payload);
    }

    private String encodeWatchSubscribeRequest(String requestId, ManagedCursor resumeAfter) {
        Map<String, Object> payload = new LinkedHashMap<String, Object>(3);
        payload.put("database_id", config.expectedDatabaseId());
        payload.put("resume_after", resumeAfter == null ? null : resumeAfter.toJsonMap());
        payload.put("scope", config.scope().toJsonMap());
        return encodeEnvelope(requestId, payload);
    }

    private String encodeEnvelope(String requestId, Map<String, Object> payload) {
        Map<String, Object> env = new LinkedHashMap<String, Object>(3);
        env.put("format", StrictMc1Json.FORMAT_MC1);
        env.put("payload", payload);
        env.put("request_id", requestId);
        String json = StrictMc1Json.encodeCanonical(env);
        if (json.length() > config.maxFrameBytes()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "encoded mc/1 request exceeds " + config.maxFrameBytes() + " bytes"
            );
        }
        return json;
    }

    private void validateActiveCoherence(ManagedCursor cursor, ManagedBinding binding) {
        if (config.isStorageNamespacePinned()) {
            if (!binding.scope().equals(config.scope())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding scope does not match configured scope"
                );
            }
        } else {
            if (!binding.scope().authorityId().equals(config.scope().authorityId())
                    || !binding.scope().cluster().equals(config.scope().cluster())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding authority/cluster does not match configured scope"
                );
            }
        }
        cursor.validateScope(config.scope(), config.expectedDatabaseId());
        if (config.expectedDatabaseId() != null && !config.expectedDatabaseId().equals(binding.databaseId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "binding database_id does not match expected database_id"
            );
        }
        if (cursor.databaseId() != null && !cursor.databaseId().equals(binding.databaseId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "cursor database_id does not match binding database_id"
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
        String code = StrictMc1Json.requireString(errBody, "code", "ErrorBody");
        return new ErrorReply(code);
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
                || "authority_unavailable".equals(reason)) {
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
                    "malformed HTTP/1.1 status line: " + lines[0]
            );
        }
        int status;
        try {
            status = Integer.parseInt(statusParts[1]);
        } catch (NumberFormatException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.WEBSOCKET_PROTOCOL_ERROR,
                    "invalid HTTP status code: " + statusParts[1]
            );
        }

        boolean upgradeOk = false;
        boolean connectionOk = false;
        String acceptVal = null;
        int contentLength = -1;
        boolean authoritySeen = false;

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
                if (authoritySeen || !expectedAuthority.equals(value)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                            "X-QuestDB-Authority header mismatch"
                    );
                }
                authoritySeen = true;
            } else if ("content-length".equalsIgnoreCase(name)) {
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
        return new ParsedUpgradeHeaders(status, contentLength);
    }

    private static byte[] readHttpHeaderBytes(InputStream in, int maxHeaderBytes) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(1024);
        int state = 0;
        while (true) {
            int b = in.read();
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

    private static String readOptionalErrorCode(InputStream in, int contentLength, int maxBytes) {
        if (contentLength <= 0 || contentLength > maxBytes) {
            return null;
        }
        try {
            byte[] body = new byte[contentLength];
            int off = 0;
            while (off < contentLength) {
                int n = in.read(body, off, contentLength - off);
                if (n < 0) {
                    return null;
                }
                off += n;
            }
            Map<String, Object> obj = StrictMc1Json.parseObject(body, maxBytes);
            validateMc1Format(obj);
            if (obj.containsKey("error")) {
                return decodeErrorReply(obj, null).code;
            }
        } catch (Exception ignored) {
            // Best-effort structured error extraction.
        }
        return null;
    }

    private static void validateMc1Format(Map<String, Object> obj) {
        String fmt = StrictMc1Json.requireString(obj, "format", "mc/1");
        if (!StrictMc1Json.FORMAT_MC1.equals(fmt)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.UNSUPPORTED_FORMAT,
                    "unsupported mc/1 format: " + fmt
            );
        }
    }

    private static final class DiscoveryWsConnection {
        private final InputStream in;
        private final int maxFrameBytes;
        private final OutputStream out;
        private final SecureRandom rng;
        private final SSLSocket socket;

        private DiscoveryWsConnection(
                SSLSocket socket,
                InputStream in,
                OutputStream out,
                SecureRandom rng,
                int maxFrameBytes
        ) {
            this.socket = socket;
            this.in = in;
            this.out = out;
            this.rng = rng;
            this.maxFrameBytes = maxFrameBytes;
        }

        private void closeQuietly() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // ignore
            }
        }

        private WsFrame readFrame(int timeoutMs) throws IOException {
            socket.setSoTimeout(Math.max(1, timeoutMs));
            ByteArrayOutputStream fragmentBuf = null;
            boolean inFragment = false;

            while (true) {
                int b0 = readByte();
                int b1 = readByte();

                boolean fin = (b0 & 0x80) != 0;
                int rsv = b0 & 0x70;
                int opcode = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                long payloadLen = b1 & 0x7F;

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
                if (payloadLen == 126L) {
                    int hi = readByte();
                    int lo = readByte();
                    payloadLen = ((hi & 0xFFL) << 8) | (lo & 0xFFL);
                } else if (payloadLen == 127L) {
                    payloadLen = 0L;
                    for (int i = 0; i < 8; i++) {
                        payloadLen = (payloadLen << 8) | (readByte() & 0xFFL);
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

                byte[] payload = readExact((int) payloadLen);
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
                        if (fragmentBuf.size() + payload.length > maxFrameBytes) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                                    "reassembled WebSocket message exceeds " + maxFrameBytes + " bytes"
                            );
                        }
                        fragmentBuf.write(payload);
                        if (fin) {
                            return new WsFrame(WsFrame.Kind.TEXT, fragmentBuf.toByteArray());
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

        private byte[] readExact(int len) throws IOException {
            byte[] outBytes = new byte[len];
            int off = 0;
            while (off < len) {
                int n = in.read(outBytes, off, len - off);
                if (n < 0) {
                    throw new EOFException("EOF reading WebSocket frame payload");
                }
                off += n;
            }
            return outBytes;
        }

        private synchronized void sendFrame(int opcode, byte[] payload) throws IOException {
            int len = payload.length;
            byte[] mask = new byte[4];
            rng.nextBytes(mask);
            int headerLen = 2 + (len <= 125 ? 0 : (len <= 65535 ? 2 : 8)) + 4;
            byte[] frame = new byte[headerLen + len];
            int pos = 0;
            frame[pos++] = (byte) (0x80 | (opcode & 0x0F));
            if (len <= 125) {
                frame[pos++] = (byte) (0x80 | len);
            } else if (len <= 65535) {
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

        private void sendPong(byte[] payload) throws IOException {
            sendFrame(OPCODE_PONG, payload);
        }

        private void sendText(String text) throws IOException {
            sendFrame(OPCODE_TEXT, text.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static final class ErrorReply {
        private final String code;

        private ErrorReply(String code) {
            this.code = code;
        }
    }

    private final class LiveWatchHandle implements WatchHandle {
        private final ManagedCursor afterCursor;
        private final WatchListener listener;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final CoordinatorWatchStateMachine stateMachine;
        private volatile DiscoveryWsConnection activeConn;
        private Thread thread;

        private LiveWatchHandle(ManagedCursor afterCursor, WatchListener listener) {
            this.afterCursor = afterCursor;
            this.listener = listener;
            this.stateMachine = new CoordinatorWatchStateMachine(
                    config.scope(),
                    config.expectedDatabaseId(),
                    config.staleThresholdMillis(),
                    config.isStorageNamespacePinned()
            );
        }

        @Override
        public void close() {
            if (!running.compareAndSet(true, false)) {
                return;
            }
            DiscoveryWsConnection conn = activeConn;
            if (conn != null) {
                conn.closeQuietly();
            }
            Thread t = thread;
            if (t != null && t != Thread.currentThread()) {
                t.interrupt();
                try {
                    t.join(2_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public boolean isViewStale() {
            return stateMachine.isViewStale();
        }

        private void start() {
            Thread t = new Thread(this::runLoop, "qdb-managed-discovery-watch");
            t.setDaemon(true);
            this.thread = t;
            t.start();
        }

        private void runLoop() {
            ManagedCursor resumeCursor = afterCursor;
            int epIdx = 0;
            long backoffMs = 50L;
            List<CoordinatorDiscoveryConfig.CoordinatorEndpoint> endpoints = config.endpoints();

            while (running.get() && !closed.get()) {
                CoordinatorDiscoveryConfig.CoordinatorEndpoint endpoint = endpoints.get(epIdx % endpoints.size());
                epIdx++;
                DiscoveryWsConnection conn = null;
                try {
                    long attachDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10L);
                    conn = connectAndUpgrade(endpoint, attachDeadline);
                    activeConn = conn;
                    String reqId = UUID.randomUUID().toString().toLowerCase(Locale.ROOT);
                    conn.sendText(encodeWatchSubscribeRequest(reqId, resumeCursor));

                    // Wait for initial attach frame (snapshot / resnapshot_required / unavailable / refused).
                    boolean attached = false;
                    while (running.get() && !attached) {
                        WsFrame frame = conn.readFrame(1_000);
                        if (frame.kind == WsFrame.Kind.PING) {
                            conn.sendPong(frame.bytes);
                            continue;
                        }
                        if (frame.kind == WsFrame.Kind.PONG) {
                            continue;
                        }
                        if (frame.kind == WsFrame.Kind.CLOSE) {
                            break;
                        }
                        attached = handleAttachFrame(frame.bytes, reqId);
                        if (!attached) {
                            // Resnapshot required or unavailable/refused: discard resumeCursor and reconnect.
                            resumeCursor = null;
                            break;
                        }
                        resumeCursor = stateMachine.currentCursor();
                    }
                    if (!attached) {
                        continue;
                    }
                    backoffMs = 50L;

                    // Stream events with bounded read timeout so staleness is observed promptly.
                    int pollSliceMs = (int) Math.min(500L, Math.max(25L, config.staleThresholdMillis() / 4L));
                    while (running.get() && !closed.get()) {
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
                                stateMachine.onResnapshotRequired();
                                listener.onResnapshotRequired("stream_closed");
                                resumeCursor = null;
                                break;
                            }
                            if (!handleStreamFrame(frame.bytes)) {
                                resumeCursor = null;
                                break;
                            }
                            resumeCursor = stateMachine.currentCursor();
                        } catch (SocketTimeoutException timeout) {
                            checkStaleness();
                        }
                    }
                } catch (Exception e) {
                    if (running.get() && !closed.get()) {
                        LOG.debug("managed discovery watch disconnected from {}: {}", endpoint, e.getMessage());
                        if (stateMachine.currentCursor() != null && !stateMachine.isResnapshotRequired()) {
                            stateMachine.onResnapshotRequired();
                            listener.onResnapshotRequired("watch_disconnected");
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
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    backoffMs = Math.min(backoffMs * 2L, 2_000L);
                }
            }
        }

        private void checkStaleness() {
            long now = System.nanoTime();
            if (stateMachine.checkSilence(now)) {
                listener.onViewStale(stateMachine.silenceMillis(now));
            }
        }

        private boolean handleAttachFrame(byte[] bytes, String expectedRequestId) {
            Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
            if (!obj.containsKey("format") && "resnapshot_required".equals(obj.get("kind"))) {
                StrictMc1Json.requireExactKeys(obj, "WatchFrame.ResnapshotRequired", "kind", "reason");
                String reason = StrictMc1Json.requireString(obj, "reason", "WatchFrame.ResnapshotRequired");
                stateMachine.onResnapshotRequired();
                listener.onResnapshotRequired(reason);
                return false;
            }
            validateMc1Format(obj);
            if (obj.containsKey("error")) {
                ErrorReply err = decodeErrorReply(obj, expectedRequestId);
                stateMachine.onResnapshotRequired();
                listener.onResnapshotRequired(err.code);
                return false;
            }
            if (obj.containsKey("outcome")) {
                LookupResult reply = decodeLookupResponse(bytes, expectedRequestId);
                stateMachine.onResnapshotRequired();
                listener.onResnapshotRequired(reply.reason());
                return false;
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
                        "expected kind='snapshot', got '" + kind + '\''
                );
            }
            ManagedCursor cursor = ManagedCursor.fromJsonMap(
                    StrictMc1Json.requireObject(obj, "cursor", "DiscoveryWatchSnapshotFrame")
            );
            WatchProjection projection = decodeProjection(
                    StrictMc1Json.requireObject(obj, "projection", "DiscoveryWatchSnapshotFrame")
            );
            stateMachine.onSnapshot(cursor, projection, System.nanoTime());
            listener.onProjection(cursor, projection);
            return true;
        }

        private boolean handleStreamFrame(byte[] bytes) {
            Map<String, Object> obj = StrictMc1Json.parseObject(bytes, config.maxFrameBytes());
            if (obj.containsKey("error")) {
                validateMc1Format(obj);
                ErrorReply err = decodeErrorReply(obj, null);
                stateMachine.onResnapshotRequired();
                listener.onResnapshotRequired(err.code);
                return false;
            }
            String kind = StrictMc1Json.requireString(obj, "kind", "WatchFrame");
            if ("resnapshot_required".equals(kind)) {
                StrictMc1Json.requireExactKeys(obj, "WatchFrame.ResnapshotRequired", "kind", "reason");
                String reason = StrictMc1Json.requireString(obj, "reason", "WatchFrame.ResnapshotRequired");
                stateMachine.onResnapshotRequired();
                listener.onResnapshotRequired(reason);
                return false;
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
                WatchProjection projection = decodeProjection(
                        StrictMc1Json.requireObject(obj, "payload", "WatchFrame.Event")
                );
                CoordinatorWatchStateMachine.EventAction action =
                        stateMachine.onEvent(streamId, prev, cursor, projection, System.nanoTime());
                if (action == CoordinatorWatchStateMachine.EventAction.DELIVERED) {
                    listener.onProjection(cursor, projection);
                    return true;
                }
                if (action == CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE) {
                    return true;
                }
                listener.onResnapshotRequired("stream_continuity_broken");
                return false;
            }
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "unknown WatchFrame kind: " + kind
            );
        }
    }

    private static final class ParsedUpgradeHeaders {
        private final int contentLength;
        private final int status;

        private ParsedUpgradeHeaders(int status, int contentLength) {
            this.status = status;
            this.contentLength = contentLength;
        }
    }

    private static final class UpgradeRefusedException extends IOException {
        private final String errorCode;
        private final int status;

        private UpgradeRefusedException(int status, String errorCode) {
            super("HTTP upgrade refused with status " + status + (errorCode != null ? " (" + errorCode + ')' : ""));
            this.status = status;
            this.errorCode = errorCode;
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
