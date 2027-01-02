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

import io.questdb.client.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.client.cutlass.qwp.websocket.WebSocketOpcode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToIntFunction;

/**
 * A simple WebSocket server for client integration testing.
 * Uses plain Java heap buffers - no native memory.
 */
public class TestWebSocketServer implements Closeable {
    // Default per-connection HTTP upgrade handshake deadline (also used as the TLS handshake SO_TIMEOUT).
    private static final long DEFAULT_HANDSHAKE_TIMEOUT_MILLIS = 10_000;
    // Upper bound on how long a connection a handler dropped keeps draining the client, waiting for it to hang
    // up, before its read thread closes the socket anyway. See ClientHandler.lingerThenClose().
    private static final long HANDLER_DROP_LINGER_MILLIS = 5_000;
    private static final InetAddress IPV4_LOOPBACK = ipv4Loopback();
    private static final Logger LOG = LoggerFactory.getLogger(TestWebSocketServer.class);
    private static final String WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    // Number of upgrades the authorization validator rejected, over the server's lifetime.
    private final AtomicInteger authRejectCount = new AtomicInteger();
    // Number of well-formed upgrade requests received, accepted or rejected, over the server's lifetime.
    private final AtomicInteger upgradeRequestCount = new AtomicInteger();
    // Authorization header value captured from each well-formed upgrade request ("" when absent), in
    // arrival order. Tests poll this to assert the token a provider supplied at each (re)handshake.
    private final BlockingQueue<String> capturedAuthHeaders = new LinkedBlockingQueue<>();
    // X-QWP-Request-Durable-Ack header value captured from each well-formed upgrade request
    // ("" when absent), in arrival order. Tests poll this to assert the exact request token
    // the client sent for a configured tier set ("true", "local", "local,replicated", ...).
    private final BlockingQueue<String> capturedDurableAckRequests = new LinkedBlockingQueue<>();
    // X-QWP-Owned-By header value captured from each well-formed upgrade request ("" when absent), in
    // arrival order.
    private final BlockingQueue<String> capturedOwnedByRequests = new LinkedBlockingQueue<>();
    private final List<ClientHandler> clients = new CopyOnWriteArrayList<>();
    private final boolean emitDurableAckHeader;
    private final WebSocketServerHandler handler;
    // Count of WebSocket connections currently live from the server's view:
    // incremented when a handshake completes, decremented when that connection's
    // read thread exits (the client closed its socket). Lets a test assert that a
    // client-side pool actually closed the connections it opened.
    private final AtomicInteger liveConnections = new AtomicInteger();
    // Number of connections currently inside ClientHandler.performHandshake().
    private final AtomicInteger pendingHandshakes = new AtomicInteger();
    private final int port;
    private final AtomicInteger roleRejectCount = new AtomicInteger();
    private final CountDownLatch roleRejectLatch = new CountDownLatch(1);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ServerSocket serverSocket;
    private final CountDownLatch startLatch = new CountDownLatch(1);
    // Number of arbitrary HTTP-status rejects that were fully written to the
    // client. Tests use this rather than an observed token pull: the provider
    // runs before the upgrade response arrives, so a pull alone does not prove
    // that the reconnect loop has entered its rejection episode.
    private final AtomicInteger statusRejectCount = new AtomicInteger();
    // Monotonic count of completed handshakes over the server's lifetime. Unlike
    // liveConnections it never decrements, so a test can confirm how many clients
    // connected even after they have all disconnected.
    private final AtomicInteger totalHandshakes = new AtomicInteger();
    private volatile Runnable acceptLoopExitHook;
    private volatile Thread acceptThread;
    // When non-null, decides every upgrade from its Authorization header value ("" when absent): a positive
    // return is the HTTP status to reject with (e.g. 401, 403), zero or less accepts. Lets a test model a
    // server that validates tokens - expired, revoked or rotated - rather than one that rejects blindly.
    private volatile ToIntFunction<String> authorizationValidator;
    // WWW-Authenticate value sent with a 401 reject (validator or setRejectWithStatus), or null for none.
    private volatile String rejectWwwAuthenticate;
    // X-QuestDB-Role value to emit on handshake responses. null = omit the
    // header (legacy behavior for tests written before role-aware failover).
    // The server emits the header on both the 101 success path and (when
    // rejectingRole != null) the 421 misdirected-request path.
    private volatile String advertisedRole;
    // When true, the server sends a SERVER_INFO frame right after a successful
    // 101 upgrade, mirroring the egress server contract (which always emits it).
    // The advertised role follows advertisedRole (STANDALONE when unset). Egress
    // QwpQueryClient tests enable this; ingress sender tests leave it off so their
    // connections carry only ACK frames.
    private volatile boolean sendServerInfo;
    private volatile int capabilities;
    // Runs on the connection's thread right before it sends SERVER_INFO, while
    // the client waits for the frame inside connect() or a failover reconnect.
    // Null for none. Set via setBeforeServerInfoHook().
    private volatile Runnable beforeServerInfoHook;
    // When true, the server fails the WebSocket upgrade on the egress read path
    // (/read...) by dropping the connection before the 101, while still serving
    // the ingest write path (/write...) normally. Lets one server + one cluster
    // config drive a build where the sender pool connects but the query pool
    // cannot. Set via setRejectReadUpgrade().
    private volatile boolean rejectReadUpgrade;
    // When non-null the next handshake responds with HTTP 421 Misdirected
    // Request + X-QuestDB-Role: <rejectingRole>, mimicking a server whose
    // QwpServerInfoProvider reports REPLICA / PRIMARY_CATCHUP. Set after
    // construction via setRejectWithRole().
    private volatile String rejectingRole;
    private volatile int rejectingStatusCode;
    // When true, 101 upgrade responses omit the X-QWP-Durable-Ack header even
    // though the server was constructed with emitDurableAckHeader=true --
    // simulating a rolling-upgrade window where an endpoint upgrades but does
    // not advertise durable ack (the drainer's capability-gap condition).
    // Live-updatable via setSuppressDurableAckHeader(), so a test can start
    // in the gap and later let the cluster "settle".
    private volatile boolean suppressDurableAckHeader;
    // When non-null, 101 upgrade responses carry this exact X-QWP-Durable-Ack value
    // instead of the granted-set echo -- simulating a server that grants a set other
    // than the one requested (e.g. "enabled" to a client asking for "local"). The
    // client must treat any token other than its expected one as a denial.
    private volatile String durableAckHeaderValue;
    // When > 0, the next handshake responds with this status code + the
    // reason phrase from {@link #rejectingStatusReason}. Used to simulate
    // 401, 403, 404, 426, 503, etc. that the failover loop should
    // classify per failover.md §6.
    private volatile String rejectingStatusReason;
    // When > 0, 101 upgrade responses advertise this value as the
    // X-QWP-Max-Batch-Size header, capping the QWP message size the client
    // builds. Lets a test force the delta-dictionary catch-up to split across
    // several frames. Live-updatable via setAdvertisedMaxBatchSize().
    private volatile int advertisedMaxBatchSize;
    private volatile boolean advertiseSchema;
    private final AtomicInteger schemaRequestCount = new AtomicInteger();
    // When true, 101 upgrade responses omit the X-QWP-Owned-By echo -- simulating a server that does not
    // know the header and ignores it.
    private volatile boolean isOwnedByEchoSuppressed;
    // When non-null, 101 upgrade responses to a request that named an owner carry this exact
    // X-QWP-Owned-By value instead of echoing the request's -- simulating a server that mangled the name.
    private volatile String ownedByEchoValue;
    // text/plain body of arbitrary-status rejects (setRejectWithStatus or the validator), or null for none.
    private volatile String rejectBody;
    // Content-Length and Content-Type values of the rejects that carry rejectBody, or null for the defaults:
    // the body's byte length and text/plain. Lets a test send headers that do not describe the body.
    private volatile String rejectBodyContentLength;
    private volatile String rejectBodyContentType;
    // How long a connection's read thread waits for the client's complete upgrade request before it closes
    // the connection. See setHandshakeTimeoutMillis().
    private volatile long handshakeTimeoutMillis = DEFAULT_HANDSHAKE_TIMEOUT_MILLIS;

    public TestWebSocketServer(WebSocketServerHandler handler) throws IOException {
        this(handler, false);
    }

    /**
     * @param emitDurableAckHeader when true, the 101 upgrade response includes
     *                             {@code X-QWP-Durable-Ack: enabled} so opted-in
     *                             clients (request_durable_ack=on) accept the
     *                             handshake. Set false to simulate an OSS server
     *                             that silently ignores the request and force
     *                             the client's early-fail check.
     */
    public TestWebSocketServer(WebSocketServerHandler handler, boolean emitDurableAckHeader) throws IOException {
        this(handler, emitDurableAckHeader, null);
    }

    /**
     * @param advertisedRole when non-null, the value of the {@code X-QuestDB-Role}
     *                       response header on the 101 handshake — used to test
     *                       that the client accepts {@code PRIMARY} / {@code STANDALONE}
     *                       handshakes. Pass {@code null} for legacy handshakes
     *                       without the header.
     */
    public TestWebSocketServer(WebSocketServerHandler handler,
                               boolean emitDurableAckHeader, String advertisedRole) throws IOException {
        this(handler, emitDurableAckHeader, advertisedRole, 0);
    }

    /**
     * @param requestedPort loopback port to bind, or {@code 0} for an
     *                      OS-assigned ephemeral port. A caller-chosen port
     *                      lets a test model a server that goes DOWN and later
     *                      comes back UP on the SAME endpoint (down-then-up
     *                      outage realism): allocate via
     *                      {@code TestPorts.findUnusedPort()}, let the client
     *                      bang on the refused port, then bind here. Carries
     *                      the standard bind-close-reuse exposure every
     *                      pre-selected-port test in this suite accepts.
     */
    public TestWebSocketServer(WebSocketServerHandler handler,
                               boolean emitDurableAckHeader, String advertisedRole,
                               int requestedPort) throws IOException {
        this(handler, emitDurableAckHeader, advertisedRole, requestedPort, false);
    }

    private TestWebSocketServer(WebSocketServerHandler handler,
                                boolean emitDurableAckHeader, String advertisedRole,
                                int requestedPort, boolean tls) throws IOException {
        this.handler = handler;
        this.emitDurableAckHeader = emitDurableAckHeader;
        this.advertisedRole = advertisedRole;
        // Bind the listener up front and hold it open for the server's whole
        // lifetime, then read the OS-assigned ephemeral port back via getPort().
        // Owning the socket from allocation to teardown closes the window in
        // which another process could grab a pre-selected port before start()
        // binds it. Pinning explicitly to IPv4 loopback (127.0.0.1) matches the
        // IPv4-only native Net transport (AF_INET) even when the JVM runs with
        // -Djava.net.preferIPv6Addresses=true, under which getLoopbackAddress()
        // would return ::1.
        serverSocket = tls
                ? TestTls.serverSocketFactory().createServerSocket(requestedPort, 50, IPV4_LOOPBACK)
                : new ServerSocket(requestedPort, 50, IPV4_LOOPBACK);
        serverSocket.setSoTimeout(100);
        this.port = serverSocket.getLocalPort();
    }

    /**
     * A server that speaks WebSocket over TLS with a self-signed certificate (see {@link TestTls}). Connect
     * with {@code wss::...;tls_verify=unsafe_off;}.
     */
    public static TestWebSocketServer tls(WebSocketServerHandler handler) throws IOException {
        return new TestWebSocketServer(handler, false, null, 0, true);
    }

    public boolean awaitRoleReject(long timeout, TimeUnit unit) throws InterruptedException {
        return roleRejectLatch.await(timeout, unit);
    }

    public boolean awaitStart(long timeout, TimeUnit unit) throws InterruptedException {
        return startLatch.await(timeout, unit);
    }

    public void setAdvertiseSchema(boolean advertiseSchema) {
        this.advertiseSchema = advertiseSchema;
    }

    @Override
    public void close() {
        running.set(false);

        // Close the listener first and wait for acceptThread to exit before
        // closing tracked clients: once acceptThread has stopped, no newly
        // accepted socket can race into clients after cleanup starts.
        try {
            serverSocket.close();
        } catch (IOException e) {
            // ignore
        }

        joinUninterruptibly(acceptThread, 5000);

        for (ClientHandler client : clients) {
            client.close();
        }
        clients.clear();
    }

    /**
     * Returns the loopback address the listener is bound to (always IPv4 {@code 127.0.0.1}).
     */
    public InetAddress getBindAddress() {
        return serverSocket.getInetAddress();
    }

    /**
     * Returns the loopback port the listener is bound to. Stable for the
     * server's whole lifetime; safe to read immediately after construction.
     */
    public int getPort() {
        return port;
    }

    public int getSchemaRequestCount() {
        return schemaRequestCount.get();
    }

    public boolean hasRequestedSchema() {
        return schemaRequestCount.get() > 0;
    }

    /**
     * Number of handshakes the server has completed over its lifetime
     * (monotonic; never decreases when clients disconnect). A handshake counts
     * before its 101 response goes out, so a client that has read the response
     * sees it counted.
     */
    public int handshakeCount() {
        return totalHandshakes.get();
    }

    /**
     * Number of upgrades the authorization validator rejected over the server's lifetime.
     */
    public int authRejectCount() {
        return authRejectCount.get();
    }

    /**
     * Closes every live client connection while the listener keeps accepting, so connected clients see a
     * dropped connection and reconnect.
     */
    public void dropAllConnections() {
        for (ClientHandler client : clients) {
            client.close();
        }
    }

    /**
     * Number of well-formed upgrade requests received over the server's lifetime, whatever the answer.
     */
    public int upgradeRequestCount() {
        return upgradeRequestCount.get();
    }

    /**
     * Installs a validator that decides every upgrade from its {@code Authorization} header value ({@code ""}
     * when absent): a positive return is the HTTP status to reject with, zero or less accepts. Pass null to
     * remove it. Runs before the role and status rejects.
     */
    public void setAuthorizationValidator(ToIntFunction<String> validator) {
        this.authorizationValidator = validator;
    }

    /**
     * {@code WWW-Authenticate} value to send with a {@code 401} reject, or null for none.
     */
    public void setRejectWwwAuthenticate(String value) {
        this.rejectWwwAuthenticate = value;
    }

    /**
     * Number of WebSocket connections currently live from the server's view.
     * Drops back to zero once every client has closed its socket.
     */
    public int liveConnectionCount() {
        return liveConnections.get();
    }

    /**
     * Number of accepted connections currently reading their HTTP upgrade request
     * inside {@code ClientHandler.performHandshake()}.
     */
    public int pendingHandshakeCount() {
        return pendingHandshakes.get();
    }

    /**
     * Authorization header value seen on the next upgrade handshake ("" if the request carried none),
     * in arrival order. Blocks up to the timeout for a handshake to arrive; returns null on timeout.
     */
    public String pollAuthorizationHeader(long timeout, TimeUnit unit) throws InterruptedException {
        return capturedAuthHeaders.poll(timeout, unit);
    }

    /**
     * Number of HTTP 421 role-reject responses sent over the server's lifetime.
     */
    public int roleRejectCount() {
        return roleRejectCount.get();
    }

    /**
     * Number of arbitrary HTTP-status reject responses sent over the server's lifetime.
     */
    public int statusRejectCount() {
        return statusRejectCount.get();
    }

    /**
     * Advertises {@code X-QWP-Max-Batch-Size: <maxBatchSize>} on subsequent
     * handshakes (live update). Pass {@code 0} to stop advertising a cap.
     */
    public void setAdvertisedMaxBatchSize(int maxBatchSize) {
        this.advertisedMaxBatchSize = maxBatchSize;
    }

    /**
     * Replaces the advertised role for subsequent handshakes (live update).
     */
    public void setAdvertisedRole(String role) {
        this.advertisedRole = role;
    }

    /**
     * Configure the server to reject the next handshake with HTTP 421 +
     * {@code X-QuestDB-Role: <role>}. Pass {@code null} to clear and resume
     * normal 101 upgrades. The setting applies to every new connection
     * until cleared, so tests can simulate a permanent replica or a node
     * that becomes primary mid-test.
     */
    public void setRejectWithRole(String role) {
        this.rejectingRole = role;
    }

    /**
     * When enabled, the server fails the WebSocket upgrade on the egress read
     * path ({@code /read/...}) while still serving the ingest write path
     * ({@code /write/...}) normally. This lets a single server, addressed by a
     * single cluster config, accept ingest senders but reject query clients --
     * e.g. to exercise build()'s unwind of an already-built sender pool when the
     * query pool fails.
     */
    public void setRejectReadUpgrade(boolean rejectReadUpgrade) {
        this.rejectReadUpgrade = rejectReadUpgrade;
    }

    /**
     * Configure the server to reject the next handshake with an arbitrary
     * HTTP status code (e.g. 401, 403, 404, 426, 503). Pass {@code 0} to
     * clear and resume normal 101 upgrades. Tests use this to drive the
     * client's terminal-vs-transient classification per failover.md §6.
     */
    public void setRejectWithStatus(int statusCode, String reasonPhrase) {
        this.rejectingStatusCode = statusCode;
        this.rejectingStatusReason = reasonPhrase;
    }

    /**
     * Blocks up to {@code timeout} for the next captured X-QWP-Request-Durable-Ack
     * header value ("" when the upgrade request carried none). Values arrive in
     * handshake order, one per well-formed upgrade request.
     */
    public String pollDurableAckRequest(long timeout, TimeUnit unit) throws InterruptedException {
        return capturedDurableAckRequests.poll(timeout, unit);
    }

    /**
     * Blocks up to {@code timeout} for the next captured X-QWP-Owned-By header value ("" when the
     * upgrade request carried none). Values arrive in handshake order, one per well-formed upgrade request.
     */
    public String pollOwnedByRequest(long timeout, TimeUnit unit) throws InterruptedException {
        return capturedOwnedByRequests.poll(timeout, unit);
    }

    /**
     * Forces 101 upgrade responses to carry this exact {@code X-QWP-Durable-Ack}
     * value instead of echoing the client's requested set. Pass null to restore
     * the echo behavior. Only takes effect on a server constructed with
     * {@code emitDurableAckHeader}.
     */
    public void setDurableAckHeaderValue(String value) {
        this.durableAckHeaderValue = value;
    }

    /**
     * When enabled, 101 upgrade responses omit the {@code X-QWP-Owned-By} echo, as a server that does not
     * know the header does.
     */
    public void setOwnedByEchoSuppressed(boolean isOwnedByEchoSuppressed) {
        this.isOwnedByEchoSuppressed = isOwnedByEchoSuppressed;
    }

    /**
     * Forces 101 upgrade responses to a request that named an owner to echo this exact
     * {@code X-QWP-Owned-By} value. Pass null to echo the request's value, as a server that accepts it does.
     */
    public void setOwnedByEchoValue(String value) {
        this.ownedByEchoValue = value;
    }

    /**
     * Sends {@code body} as the {@code text/plain} body of arbitrary-status rejects, or none when null.
     */
    public void setRejectBody(String body) {
        this.rejectBody = body;
    }

    /**
     * Overrides the {@code Content-Type} and {@code Content-Length} values of the rejects that carry a
     * {@link #setRejectBody body}, so that a test can send headers that do not describe it. A null value
     * restores its default: {@code text/plain}, and the byte length of the body.
     */
    public void setRejectBodyHeaders(String contentType, String contentLength) {
        this.rejectBodyContentType = contentType;
        this.rejectBodyContentLength = contentLength;
    }

    /**
     * When enabled, 101 upgrade responses omit the {@code X-QWP-Durable-Ack}
     * header even on a server constructed with {@code emitDurableAckHeader} —
     * the next opted-in connect ({@code request_durable_ack=on}) observes a
     * durable-ack capability gap. Pass {@code false} to clear and resume
     * advertising, the way a rolling upgrade eventually settles. The setting
     * applies to every new handshake until cleared.
     */
    public void setSuppressDurableAckHeader(boolean suppressDurableAckHeader) {
        this.suppressDurableAckHeader = suppressDurableAckHeader;
    }

    /**
     * When enabled, the server sends a {@code SERVER_INFO} frame immediately
     * after a successful 101 upgrade on the egress read path ({@code /read/...}),
     * the way a real egress endpoint does. Ingest write-path ({@code /write/...})
     * connections never receive it -- their ACK-only response stream would choke
     * on an unexpected frame -- so one server can serve both an ingest and a
     * query pool from a single cluster config. The advertised role follows
     * {@link #setAdvertisedRole}, defaulting to {@code STANDALONE}.
     */
    public void setSendServerInfo(boolean sendServerInfo) {
        this.sendServerInfo = sendServerInfo;
    }

    /**
     * Runs {@code hook} on each egress connection right before the server sends
     * its {@code SERVER_INFO} frame, which the client awaits inside
     * {@code connect()} or a failover reconnect. Lets a test act at a fixed
     * point of the client's connect sequence. Null removes the hook.
     */
    public void setBeforeServerInfoHook(Runnable hook) {
        this.beforeServerInfoHook = hook;
    }

    /**
     * How long each connection may take to complete its TLS handshake (when TLS is enabled) and to deliver
     * its complete HTTP upgrade request before the server closes it. Defaults to 10 seconds. Applies to
     * connections entering TLS or HTTP handshake reading after the call.
     */
    public void setHandshakeTimeoutMillis(long handshakeTimeoutMillis) {
        if (handshakeTimeoutMillis <= 0) {
            throw new IllegalArgumentException("handshakeTimeoutMillis must be > 0: " + handshakeTimeoutMillis);
        }
        this.handshakeTimeoutMillis = handshakeTimeoutMillis;
    }

    // Advertised SERVER_INFO capabilities. CAP_ZONE is unsupported here: the
    // frame builder emits no zone_id trailer.
    public void setCapabilities(int capabilities) {
        this.capabilities = capabilities;
    }

    private static byte[] buildServerInfoFrame(byte role, int capabilities) {
        byte[] clusterId = "questdb".getBytes(StandardCharsets.UTF_8);
        byte[] nodeId = "test-node".getBytes(StandardCharsets.UTF_8);
        int bodyLen = 1 + 1 + 8 + 4 + 8 + 2 + clusterId.length + 2 + nodeId.length;
        ByteBuffer bb = ByteBuffer.allocate(12 + bodyLen).order(ByteOrder.LITTLE_ENDIAN);
        bb.put((byte) 'Q').put((byte) 'W').put((byte) 'P').put((byte) '1');
        bb.put((byte) 1);       // version
        bb.put((byte) 0);       // flags
        bb.putShort((short) 0); // table_count (unused for control frames)
        bb.putInt(bodyLen);     // payload_length
        bb.put((byte) 0x18);    // SERVER_INFO msg_kind
        bb.put(role);
        bb.putLong(0L);         // epoch
        bb.putInt(capabilities); // CAP_ZONE unsupported here -> no zone_id trailer
        bb.putLong(1L);         // server_wall_ns (positive)
        bb.putShort((short) clusterId.length);
        bb.put(clusterId);
        bb.putShort((short) nodeId.length);
        bb.put(nodeId);
        return bb.array();
    }

    private static void appendUnmaskedFrame(ByteArrayOutputStream frames, int opcode, byte[] payload) {
        frames.write(0x80 | (opcode & 0x0F));
        int length = payload.length;
        if (length <= 125) {
            frames.write(length);
        } else if (length <= 65_535) {
            frames.write(126);
            frames.write((length >> 8) & 0xFF);
            frames.write(length & 0xFF);
        } else {
            frames.write(127);
            for (int shift = 56; shift >= 0; shift -= 8) {
                frames.write((int) (((long) length >>> shift) & 0xFF));
            }
        }
        frames.write(payload, 0, length);
    }

    private static InetAddress ipv4Loopback() {
        try {
            return InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        } catch (UnknownHostException e) {
            throw new AssertionError("invalid IPv4 loopback literal", e);
        }
    }

    /**
     * Joins {@code thread} up to {@code timeoutMillis} without returning early on interrupts,
     * restoring the caller's interrupt flag on exit.
     */
    public static void joinUninterruptibly(Thread thread, long timeoutMillis) {
        if (thread == null || thread == Thread.currentThread()) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            while (thread.isAlive()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                // Pass at least 1 ms while nanoseconds remain so join(0) never waits indefinitely.
                long waitMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
                try {
                    thread.join(waitMillis);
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

    // Package-private for TestWebSocketServerHandshakeTest.
    void setAcceptLoopExitHook(Runnable hook) {
        this.acceptLoopExitHook = hook;
    }

    // Package-private for TestWebSocketServerHandshakeTest.
    boolean isAcceptThreadAlive() {
        Thread t = acceptThread;
        return t != null && t.isAlive();
    }

    // Package-private for TestWebSocketServerHandshakeTest.
    int openClientSocketCount() {
        int open = 0;
        for (ClientHandler client : clients) {
            if (!client.socket.isClosed()) {
                open++;
            }
        }
        return open;
    }

    private static boolean isReadPath(String path) {
        return path != null && path.startsWith("/read");
    }

    private static byte roleByte(String role) {
        if (role == null) {
            return 0; // ROLE_STANDALONE
        }
        switch (role) {
            case "PRIMARY":
                return 1;
            case "REPLICA":
                return 2;
            case "PRIMARY_CATCHUP":
                return 3;
            default:
                return 0; // STANDALONE
        }
    }

    public void start() throws IOException {
        if (running.getAndSet(true)) {
            return;
        }

        // The listener is already bound (see the constructor); just spin up the
        // accept loop on it.
        acceptThread = new Thread(() -> {
            startLatch.countDown();
            try {
                while (running.get()) {
                    try {
                        Socket clientSocket = serverSocket.accept();
                        if (!running.get()) {
                            try {
                                clientSocket.close();
                            } catch (IOException ignored) {
                                // server is shutting down
                            }
                            break;
                        }
                        clientSocket.setTcpNoDelay(true);
                        ClientHandler clientHandler = new ClientHandler(clientSocket);
                        clients.add(clientHandler);
                        clientHandler.start();
                    } catch (SocketTimeoutException e) {
                        // expected, check running flag
                    } catch (IOException e) {
                        if (running.get()) {
                            LOG.error("Accept error", e);
                        }
                    }
                }
            } finally {
                Runnable hook = acceptLoopExitHook;
                if (hook != null) {
                    hook.run();
                }
            }
        }, "WebSocket-Accept");
        acceptThread.start();
    }

    /**
     * Interface for handling WebSocket server events.
     */
    public interface WebSocketServerHandler {
        default void onBinaryMessage(ClientHandler client, byte[] data) {
        }

        default void onOpen(ClientHandler client) {
        }

        default void onPong(ClientHandler client, byte[] data) {
        }

        default void onPing(ClientHandler client) {
        }
    }

    /**
     * Handles a single WebSocket client connection.
     */
    public class ClientHandler implements Closeable {
        private final ByteBuffer recvBuffer = ByteBuffer.allocate(65_536).order(ByteOrder.BIG_ENDIAN);
        private final AtomicBoolean running = new AtomicBoolean(false);
        private final Socket socket;
        // Set by close() when a handler drops this connection from inside one of its own callbacks, i.e. on the
        // read thread. Read only by that thread, which then lingers and closes the socket itself.
        private boolean droppedByHandler;
        private InputStream in;
        private boolean isClosed;
        private OutputStream out;
        private volatile Thread readThread;
        // Request path from the WebSocket upgrade GET line (e.g. /write/v4,
        // /read/v1). Captured during the handshake so the post-upgrade logic can
        // distinguish ingest from egress connections.
        private String requestPath = "";

        ClientHandler(Socket socket) {
            this.socket = socket;
            recvBuffer.flip(); // start with nothing readable
        }

        /**
         * Closes this connection. Called from a handler callback -- the scripted mid-stream wire drop -- it
         * delivers every frame the handler already wrote and then ends the stream with an orderly FIN; called
         * from any other thread (server teardown) it closes the socket immediately and joins the read thread.
         */
        @Override
        public void close() {
            running.set(false);
            Thread thread = readThread;
            if (Thread.currentThread() == thread) {
                // A handler is dropping the connection from one of its own callbacks: "ack, then drop the
                // wire". A plain socket.close() here aborts the connection with an RST whenever the client has
                // frames in flight that this thread has not read yet - the normal case mid-stream, as clients
                // pipeline - and the kernel then also discards everything it has not transmitted yet, i.e. the
                // frames this handler wrote a moment ago. The client sees "connection reset" instead of its
                // acks, so the script silently degrades to "drop". Half-close instead: the FIN queues behind
                // every frame already written. The read loop stops once the callback returns, and
                // lingerThenClose() drains the client until it hangs up before closing the socket. No join
                // either: it would wait on this very thread for its whole timeout, while the caller may hold a
                // lock (a synchronized handler) that every other connection's callbacks need.
                droppedByHandler = true;
                try {
                    socket.shutdownOutput();
                } catch (IOException e) {
                    // already shut down, or the client is gone; lingerThenClose() still closes the socket
                }
                return;
            }
            try {
                // FIN after the frames already written, never an RST: closing with unread input
                // resets the connection and purges anything still queued for the peer.
                socket.shutdownOutput();
            } catch (IOException e) {
                // ignore
            }
            try {
                socket.close();
            } catch (IOException e) {
                // ignore
            }
            joinUninterruptibly(thread, 5000);
        }

        public synchronized void sendBinary(byte[] data) throws IOException {
            writeFrame(WebSocketOpcode.BINARY, data, data.length);
        }

        public synchronized void sendPing(byte[] data) throws IOException {
            writeFrame(WebSocketOpcode.PING, data, data.length);
        }

        /**
         * Writes a binary frame in socket writes of at most {@code chunkBytes}.
         * Over TLS every write becomes its own record (records cap at 16 KiB),
         * so this controls the record sizes the client has to decrypt.
         */
        public synchronized void sendBinaryInChunks(byte[] data, int chunkBytes) throws IOException {
            ByteArrayOutputStream frame = new ByteArrayOutputStream(data.length + 14);
            appendUnmaskedFrame(frame, WebSocketOpcode.BINARY, data);
            byte[] bytes = frame.toByteArray();
            for (int off = 0; off < bytes.length; off += chunkBytes) {
                out.write(bytes, off, Math.min(chunkBytes, bytes.length - off));
            }
            out.flush();
        }

        /**
         * Writes a binary frame and then a close frame with one socket write,
         * so the client reads the close right behind the binary frame -- the
         * way a server answering its last frame on the way out flushes both.
         */
        public synchronized void sendBinaryThenClose(byte[] data, int code, String reason) throws IOException {
            byte[] reasonBytes = (reason != null && !reason.isEmpty())
                    ? reason.getBytes(StandardCharsets.UTF_8) : new byte[0];
            byte[] closePayload = new byte[2 + reasonBytes.length];
            closePayload[0] = (byte) ((code >> 8) & 0xFF);
            closePayload[1] = (byte) (code & 0xFF);
            System.arraycopy(reasonBytes, 0, closePayload, 2, reasonBytes.length);
            ByteArrayOutputStream frames = new ByteArrayOutputStream(data.length + closePayload.length + 20);
            appendUnmaskedFrame(frames, WebSocketOpcode.BINARY, data);
            appendUnmaskedFrame(frames, WebSocketOpcode.CLOSE, closePayload);
            out.write(frames.toByteArray());
            out.flush();
        }

        public synchronized void sendClose(int code, String reason) throws IOException {
            byte[] reasonBytes = (reason != null && !reason.isEmpty())
                    ? reason.getBytes(StandardCharsets.UTF_8) : new byte[0];
            byte[] payload = new byte[2 + reasonBytes.length];
            payload[0] = (byte) ((code >> 8) & 0xFF);
            payload[1] = (byte) (code & 0xFF);
            System.arraycopy(reasonBytes, 0, payload, 2, reasonBytes.length);
            writeFrame(WebSocketOpcode.CLOSE, payload, payload.length);
        }

        private String computeAcceptKey(String key) {
            try {
                MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
                sha1.update((key + WEBSOCKET_GUID).getBytes(StandardCharsets.US_ASCII));
                return Base64.getEncoder().encodeToString(sha1.digest());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        private void handleRead() {
            while (recvBuffer.remaining() >= 2) {
                recvBuffer.mark();

                int byte0 = recvBuffer.get() & 0xFF;
                int byte1 = recvBuffer.get() & 0xFF;

                int opcode = byte0 & 0x0F;
                boolean isMasked = (byte1 & 0x80) != 0;
                int lengthField = byte1 & 0x7F;

                long payloadLength;
                if (lengthField <= 125) {
                    payloadLength = lengthField;
                } else if (lengthField == 126) {
                    if (recvBuffer.remaining() < 2) {
                        recvBuffer.reset();
                        return;
                    }
                    payloadLength = (recvBuffer.get() & 0xFF) << 8 | (recvBuffer.get() & 0xFF);
                } else {
                    if (recvBuffer.remaining() < 8) {
                        recvBuffer.reset();
                        return;
                    }
                    payloadLength = recvBuffer.getLong();
                }

                int maskKeySize = isMasked ? 4 : 0;
                if (recvBuffer.remaining() < maskKeySize + payloadLength) {
                    recvBuffer.reset();
                    return;
                }

                byte[] maskKey = null;
                if (isMasked) {
                    maskKey = new byte[4];
                    recvBuffer.get(maskKey);
                }

                byte[] payload = new byte[(int) payloadLength];
                recvBuffer.get(payload);

                if (isMasked) {
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] ^= maskKey[i & 3];
                    }
                }

                switch (opcode) {
                    case WebSocketOpcode.BINARY:
                        handler.onBinaryMessage(this, payload);
                        break;
                    case WebSocketOpcode.PING:
                        handler.onPing(this);
                        try {
                            writeFrame(WebSocketOpcode.PONG, payload, payload.length);
                        } catch (IOException e) {
                            LOG.error("Failed to send pong", e);
                        }
                        break;
                    case WebSocketOpcode.PONG:
                        handler.onPong(this, payload);
                        break;
                    case WebSocketOpcode.CLOSE: {
                        int code = WebSocketCloseCode.NORMAL_CLOSURE;
                        if (payload.length >= 2) {
                            code = ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF);
                        }
                        try {
                            sendClose(code, null);
                        } catch (IOException e) {
                            // client may have already disconnected
                        }
                        ClientHandler.this.running.set(false);
                        isClosed = true;
                        break;
                    }
                }
            }

            recvBuffer.compact();
            recvBuffer.flip();
        }

        // Runs on the read thread once a handler has dropped the connection (see close()). The FIN is already
        // queued behind the frames the handler wrote; keep reading - and discarding - whatever the client still
        // sends until it closes its side, so the final close() never finds unread input, the condition that turns
        // it into an RST and throws away frames still on their way out. Bounded, so a client that never hangs up
        // cannot pin the thread; the server's close() cuts it short by closing the socket under the read.
        private void lingerThenClose() {
            final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(HANDLER_DROP_LINGER_MILLIS);
            final byte[] discard = new byte[8192];
            try {
                while (System.nanoTime() < deadline) {
                    try {
                        if (in.read(discard) < 0) {
                            break;
                        }
                    } catch (SocketTimeoutException e) {
                        // the SO_TIMEOUT tick; keep waiting for the client's FIN
                    }
                }
            } catch (IOException e) {
                // reset by the client, or closed by the server's close(): nothing left to deliver
            } finally {
                try {
                    socket.close();
                } catch (IOException e) {
                    // ignore
                }
            }
        }

        private boolean performHandshake() throws IOException {
            pendingHandshakes.incrementAndGet();
            try {
                StringBuilder request = new StringBuilder();
                byte[] buf = new byte[1];
                final long startNanos = System.nanoTime();
                final long timeoutMillis = handshakeTimeoutMillis;
                final long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
                while (TestWebSocketServer.this.running.get() && running.get()) {
                    if (Math.max(0L, System.nanoTime() - startNanos) >= timeoutNanos) {
                        return failHandshakeTimeout(timeoutMillis);
                    }
                    int read;
                    try {
                        read = in.read(buf);
                    } catch (SocketTimeoutException e) {
                        // The 100 ms SO_TIMEOUT is the polling tick of this thread, not a deadline for
                        // the client: keep waiting until handshakeTimeoutMillis expires, then close the
                        // socket so the client observes end of stream instead of hanging.
                        if (Math.max(0L, System.nanoTime() - startNanos) < timeoutNanos) {
                            continue;
                        }
                        return failHandshakeTimeout(timeoutMillis);
                    }
                    if (read <= 0) {
                        return false;
                    }
                    request.append((char) buf[0]);
                    int len = request.length();
                    if (len >= 4
                            && request.charAt(len - 4) == '\r'
                            && request.charAt(len - 3) == '\n'
                            && request.charAt(len - 2) == '\r'
                            && request.charAt(len - 1) == '\n') {
                        break;
                    }
                    if (len > 8192) {
                        return false;
                    }
                }
                if (!TestWebSocketServer.this.running.get() || !running.get()) {
                    return false;
                }

                String key = null;
                String authorization = "";
                String durableAckRequest = "";
                String ownedByRequest = "";
                String[] lines = request.toString().split("\r\n");
                if (lines.length > 0) {
                    // GET <path> HTTP/1.1
                    String[] parts = lines[0].split(" ");
                    if (parts.length >= 2) {
                        requestPath = parts[1];
                    }
                }
                for (String line : lines) {
                    String lower = line.toLowerCase();
                    if (lower.startsWith("sec-websocket-key:")) {
                        key = line.substring(18).trim();
                    } else if (lower.startsWith("authorization:")) {
                        authorization = line.substring("authorization:".length()).trim();
                    } else if (lower.startsWith("x-qwp-request-durable-ack:")) {
                        durableAckRequest = line.substring("x-qwp-request-durable-ack:".length()).trim();
                    } else if (lower.startsWith("x-qwp-owned-by:")) {
                        ownedByRequest = line.substring("x-qwp-owned-by:".length()).trim();
                    }
                }

                if (key == null) {
                    return false;
                }
                upgradeRequestCount.incrementAndGet();
                capturedAuthHeaders.add(authorization);
                capturedDurableAckRequests.add(durableAckRequest);
                if (request.toString().toLowerCase(java.util.Locale.ROOT)
                        .contains("x-qwp-request-schema: true\r\n")) {
                    schemaRequestCount.incrementAndGet();
                }
                capturedOwnedByRequests.add(ownedByRequest);

                // Read-path reject: drop the egress upgrade before the 101 so the
                // query pool's connect fails fast, while ingest write-path upgrades
                // still complete on this same server.
                if (rejectReadUpgrade && isReadPath(requestPath)) {
                    // Drop the connection before the 101, so the client fails its
                    // upgrade at once instead of waiting out its auth timeout.
                    close();
                    return false;
                }

                // Token-validating reject path: the validator inspects the presented credential.
                ToIntFunction<String> validator = authorizationValidator;
                if (validator != null) {
                    int status = validator.applyAsInt(authorization);
                    if (status > 0) {
                        // Count before the client can observe the reject: a test reads authRejectCount() as soon as the
                        // client has handled the response, and counting after the flush races that read.
                        authRejectCount.incrementAndGet();
                        writeStatusReject(status, status == 401 ? "Unauthorized" : status == 403 ? "Forbidden" : "Rejected");
                        return false;
                    }
                }

                // Arbitrary-status reject path: tests use setRejectWithStatus
                // to drive the failover loop's terminal-vs-transient
                // classification (failover.md §6).
                int customStatus = rejectingStatusCode;
                if (customStatus > 0) {
                    statusRejectCount.incrementAndGet();
                    writeStatusReject(customStatus, rejectingStatusReason != null ? rejectingStatusReason : "");
                    return false;
                }
                // Role-aware reject path: emit a 421 Misdirected Request +
                // X-QuestDB-Role: <role> response so the client treats this
                // node as REPLICA / PRIMARY_CATCHUP and rotates to the next
                // configured address. Mirrors what QwpWebSocketUpgradeProcessor
                // does on a server whose QwpServerInfoProvider reports a
                // non-writable role.
                String reject = rejectingRole;
                if (reject != null) {
                    String sb = "HTTP/1.1 421 Misdirected Request\r\n" +
                            "Connection: close\r\n" +
                            "Content-Length: 0\r\n" +
                            "X-QuestDB-Role: " + reject + "\r\n" +
                            "\r\n";
                    roleRejectCount.incrementAndGet();
                    out.write(sb.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    roleRejectLatch.countDown();
                    return false;
                }

                String acceptKey = computeAcceptKey(key);

                StringBuilder sb = new StringBuilder()
                        .append("HTTP/1.1 101 Switching Protocols\r\n")
                        .append("Upgrade: websocket\r\n")
                        .append("Connection: Upgrade\r\n")
                        .append("Sec-WebSocket-Accept: ").append(acceptKey).append("\r\n");
                if (emitDurableAckHeader && !suppressDurableAckHeader) {
                    String granted = durableAckHeaderValue;
                    if (granted == null) {
                        // Grant exactly what the client asked for: the legacy "true"
                        // request is confirmed with the "enabled" token, an explicit
                        // tier list is echoed verbatim. A client that did not ask
                        // still sees "enabled" -- it ignores the header without the
                        // opt-in.
                        granted = durableAckRequest.isEmpty() || "true".equalsIgnoreCase(durableAckRequest)
                                ? "enabled"
                                : durableAckRequest;
                    }
                    sb.append("X-QWP-Durable-Ack: ").append(granted).append("\r\n");
                }
                if (advertiseSchema && request.toString().toLowerCase(java.util.Locale.ROOT).contains("x-qwp-request-schema: true\r\n")) {
                    sb.append("X-QWP-Schema: enabled\r\n");
                }
                String role = advertisedRole;
                if (role != null) {
                    sb.append("X-QuestDB-Role: ").append(role).append("\r\n");
                }
                int maxBatch = advertisedMaxBatchSize;
                if (maxBatch > 0) {
                    sb.append("X-QWP-Max-Batch-Size: ").append(maxBatch).append("\r\n");
                }
                if (!ownedByRequest.isEmpty() && !isOwnedByEchoSuppressed) {
                    String echo = ownedByEchoValue;
                    sb.append("X-QWP-Owned-By: ").append(echo != null ? echo : ownedByRequest).append("\r\n");
                }
                sb.append("\r\n");
                // Count before the client can observe the upgrade, as for the rejects above: a test
                // reads the counts as soon as its client has handled the response.
                totalHandshakes.incrementAndGet();
                out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
                out.flush();

                return true;
            } finally {
                pendingHandshakes.decrementAndGet();
            }
        }

        private boolean failHandshakeTimeout(long timeoutMillis) throws IOException {
            if (TestWebSocketServer.this.running.get() && running.get()) {
                LOG.error("Upgrade request not received within {}ms, closing the connection", timeoutMillis);
            }
            running.set(false);
            socket.close();
            return false;
        }

        private void writeStatusReject(int status, String reason) throws IOException {
            String body = rejectBody;
            byte[] bodyBytes = body != null ? body.getBytes(StandardCharsets.UTF_8) : new byte[0];
            StringBuilder sb = new StringBuilder()
                    .append("HTTP/1.1 ").append(status).append(' ').append(reason).append("\r\n")
                    .append("Connection: close\r\n");
            String contentLength = Integer.toString(bodyBytes.length);
            if (body != null) {
                String contentType = rejectBodyContentType;
                sb.append("Content-Type: ").append(contentType != null ? contentType : "text/plain").append("\r\n");
                String contentLengthOverride = rejectBodyContentLength;
                if (contentLengthOverride != null) {
                    contentLength = contentLengthOverride;
                }
            }
            sb.append("Content-Length: ").append(contentLength).append("\r\n");
            String challenge = rejectWwwAuthenticate;
            if (status == 401 && challenge != null) {
                sb.append("WWW-Authenticate: ").append(challenge).append("\r\n");
            }
            sb.append("\r\n");
            // one write, so the body arrives with the headers, as the QuestDB server sends it
            byte[] head = sb.toString().getBytes(StandardCharsets.US_ASCII);
            byte[] response = new byte[head.length + bodyBytes.length];
            System.arraycopy(head, 0, response, 0, head.length);
            System.arraycopy(bodyBytes, 0, response, head.length, bodyBytes.length);
            out.write(response);
            out.flush();
        }

        private synchronized void writeFrame(int opcode, byte[] payload, int length) throws IOException {
            // first byte: FIN + opcode
            out.write(0x80 | (opcode & 0x0F));

            // payload length (unmasked - server to client)
            if (length <= 125) {
                out.write(length);
            } else if (length <= 65_535) {
                out.write(126);
                out.write((length >> 8) & 0xFF);
                out.write(length & 0xFF);
            } else {
                out.write(127);
                ByteBuffer lenBuf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
                lenBuf.putLong(length);
                out.write(lenBuf.array());
            }

            // payload
            out.write(payload, 0, length);
            out.flush();
        }

        void start() {
            if (running.getAndSet(true)) {
                return;
            }

            readThread = new Thread(() -> {
                try {
                    if (socket instanceof javax.net.ssl.SSLSocket) {
                        // finish the TLS handshake under the configured handshake timeout before the
                        // short polling timeout below applies to every read
                        socket.setSoTimeout((int) Math.min(handshakeTimeoutMillis, Integer.MAX_VALUE));
                        ((javax.net.ssl.SSLSocket) socket).startHandshake();
                    }
                    socket.setSoTimeout(100);

                    in = socket.getInputStream();
                    out = socket.getOutputStream();

                    if (!performHandshake()) {
                        if (TestWebSocketServer.this.running.get() && running.get()) {
                            LOG.error("Handshake failed");
                        }
                        return;
                    }
                    liveConnections.incrementAndGet();

                    try {
                        handler.onOpen(this);
                        // SERVER_INFO is an egress-only frame: send it only on a
                        // read-path (query) connection. An ingest write-path
                        // connection parses every inbound frame as an ACK and
                        // would fail on it.
                        if (sendServerInfo && isReadPath(requestPath)) {
                            Runnable hook = beforeServerInfoHook;
                            if (hook != null) {
                                hook.run();
                            }
                            sendBinary(buildServerInfoFrame(roleByte(advertisedRole), capabilities));
                        }

                        byte[] readBuf = new byte[8192];

                        while (running.get() && !isClosed) {
                            int read;
                            try {
                                read = in.read(readBuf);
                            } catch (SocketTimeoutException e) {
                                continue;
                            }
                            if (read <= 0) {
                                break;
                            }

                            // append to recvBuffer
                            recvBuffer.compact();
                            if (recvBuffer.remaining() < read) {
                                // should not happen with 64k buffer in tests
                                LOG.error("Receive buffer overflow");
                                break;
                            }
                            recvBuffer.put(readBuf, 0, read);
                            recvBuffer.flip();

                            handleRead();
                        }
                    } finally {
                        liveConnections.decrementAndGet();
                    }
                } catch (IOException e) {
                    if (running.get()) {
                        LOG.error("Client error", e);
                    }
                } finally {
                    if (droppedByHandler) {
                        lingerThenClose();
                    } else {
                        try {
                            socket.close();
                        } catch (IOException e) {
                            // ignore
                        }
                    }
                }
            }, "WebSocket-Client-" + socket.getPort());
            readThread.start();
        }
    }
}
