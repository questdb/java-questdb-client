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

package io.questdb.client.cutlass.http.client;

import io.questdb.client.HttpClientConfiguration;
import io.questdb.client.cutlass.auth.CredentialRedaction;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpOwnedByMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpVersionMismatchException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.client.cutlass.qwp.websocket.WebSocketFrameParser;
import io.questdb.client.cutlass.qwp.websocket.WebSocketOpcode;
import io.questdb.client.network.IOOperation;
import io.questdb.client.network.Net;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.Socket;
import io.questdb.client.network.SocketFactory;
import io.questdb.client.network.TlsSessionInitFailedException;
import io.questdb.client.std.Chars;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Misc;
import io.questdb.client.std.QuietCloseable;
import io.questdb.client.std.SecureRnd;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.Vect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Zero-GC WebSocket client built on QuestDB's native socket infrastructure.
 * <p>
 * This client uses native memory buffers and non-blocking I/O with
 * platform-specific event notification (epoll/kqueue/select).
 * <p>
 * Features:
 * <ul>
 *   <li>Zero-copy send path using {@link WebSocketSendBuffer}</li>
 *   <li>Automatic ping/pong handling</li>
 *   <li>TLS support</li>
 *   <li>Connection keep-alive</li>
 * </ul>
 * <p>
 * Thread safety: This class is NOT thread-safe. Each connection should be
 * accessed from a single thread at a time.
 */
public abstract class WebSocketClient implements QuietCloseable {

    private static final int DEFAULT_RECV_BUFFER_SIZE = 65536;
    private static final int DEFAULT_SEND_BUFFER_SIZE = 65536;
    private static final Logger LOG = LoggerFactory.getLogger(WebSocketClient.class);
    // Cap on the body bytes of a rejected upgrade read for its reason, see extractRejectReason().
    private static final int MAX_REJECT_REASON_BYTES = 4096;
    // tryParseFrame() return values
    private static final int PARSE_INCOMPLETE = 0;
    private static final int PARSE_NEED_MORE = -1;
    private static final int PARSE_OK = 1;
    // Upper-case, as RFC 3986 section 2.1 recommends for percent-encoding, and as the server echoes it.
    private static final char[] PERCENT_ENCODING_HEX_DIGITS = "0123456789ABCDEF".toCharArray();
    private static final String QUESTDB_ERROR_CODE_HEADER_NAME = "X-QuestDB-Error-Code:";
    private static final String QUESTDB_ROLE_HEADER_NAME = "X-QuestDB-Role:";
    private static final String QUESTDB_ZONE_HEADER_NAME = "X-QuestDB-Zone:";
    private static final String QWP_CONTENT_ENCODING_HEADER_NAME = "X-QWP-Content-Encoding:";
    private static final String QWP_DURABLE_ACK_HEADER_NAME = "X-QWP-Durable-Ack:";
    private static final String QWP_MANAGED_BINDING_HEADER_NAME = "X-QWP-Managed-Binding:";
    private static final String QWP_MANAGED_FORMAT_HEADER_NAME = "X-QWP-Managed-Format:";
    private static final String QWP_MAX_BATCH_SIZE_HEADER_NAME = "X-QWP-Max-Batch-Size:";
    private static final String QWP_OWNED_BY_HEADER_NAME = "X-QWP-Owned-By:";
    private static final String QWP_SCHEMA_ENABLED_VALUE = "enabled";
    private static final String QWP_SCHEMA_HEADER_NAME = "X-QWP-Schema:";
    private static final String QWP_VERSION_HEADER_NAME = "X-QWP-Version:";
    private static final ThreadLocal<MessageDigest> SHA1_DIGEST = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-1");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-1 not available", e);
        }
    });
    private static final byte[] WEBSOCKET_GUID_BYTES = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11".getBytes(StandardCharsets.US_ASCII);
    protected final NetworkFacade nf;
    protected final Socket socket;
    private final int configuredHttpHeaderCapacity;
    private final WebSocketSendBuffer controlFrameBuffer;
    private final int defaultTimeout;
    private final WebSocketFrameParser frameParser;
    private final int maxRecvBufSize;
    private final SecureRnd rnd;
    private final WebSocketSendBuffer sendBuffer;
    // Written by whichever closer wins the CAS in close(); read by the I/O
    // thread in checkConnected()/sendFrame()/receiveFrame(). An AtomicBoolean
    // (not a bare volatile check-then-act) so concurrent closers cannot both
    // enter close() and double-run disconnect()/Unsafe.free.
    private final AtomicBoolean closed = new AtomicBoolean();
    // See awaitReadableOrWake/wake. wakeLock serialises wake() with close().
    private final Object wakeLock = new Object();
    private int doorbell = -1;
    // True after a recv() found nothing. Until the next send or
    // awaitReadableOrWake, tryReceiveFrame answers false without a syscall:
    // the I/O loop's pre-park receive pass otherwise repeats the EAGAIN it got
    // on the previous iteration. I/O-thread-only, like the recv buffer.
    private boolean recvDrained;
    // Upper bound (ms) on the TCP connect. <= 0 disables the application-level
    // timeout and falls back to the OS connect timeout. Seeded from the
    // configuration; the QWP sender may override it via setConnectTimeout().
    private int connectTimeoutMillis;
    private int fragmentBufPos;
    private long fragmentBufPtr;       // native buffer for accumulating fragment payloads
    private int fragmentBufSize;
    // Fragmentation state (RFC 6455 Section 5.4)
    private int fragmentOpcode = -1;   // opcode of first fragment, -1 = not in a fragmented message
    // Handshake key for verification
    private String handshakeKey;
    // Connection state
    private CharSequence host;
    private int port;
    // QWP version negotiation
    // Verbatim header value sent as X-QWP-Accept-Encoding during upgrade, e.g.
    // "zstd;level=1,raw". When null, the header is omitted and the server ships
    // batches uncompressed. The RESULT_BATCH decoder branches on FLAG_ZSTD in
    // every frame -- that's the authoritative signal for whether a given
    // payload is compressed. The echoed X-QWP-Content-Encoding response header
    // is parsed in addition (into {@link #serverNegotiatedZstdLevel}) so user
    // code and tests can observe the level the server actually applied, which
    // matters when the server uses qwp.egress.compression.force.level to cap
    // or pin the level regardless of the client's request.
    private String qwpAcceptEncoding;
    private String qwpClientId;
    // Client-requested per-batch row cap advertised via X-QWP-Max-Batch-Rows.
    // 0 means "omit the header" (server uses its default cap). Server may clamp
    // down to its own hard limit.
    private int qwpMaxBatchRows;
    private int qwpMaxVersion = 1;
    // Owner of the tables and columns the connection auto-creates, or null, and its X-QWP-Owned-By value,
    // percent-encoded by encodeOwnedBy(). The server echoes the value in the 101 response when it accepts it.
    private String qwpOwnedBy;
    private String qwpOwnedByHeaderValue;
    // Requested durable-ack tier set (DurableAckTiers bitmask), sent as
    // X-QWP-Request-Durable-Ack: <DurableAckTiers.requestHeaderValue>
    private int qwpDurableAckTiers = DurableAckTiers.NONE;
    // Optional Seam 2 managed binding sent on upgrade and verified verbatim on HTTP 101.
    private ManagedBinding qwpManagedBinding;
    // Optional TLS SNI / peer SAN identity override (used in managed mode for binding.tlsIdentity()).
    private String tlsPeerName;
    // Sent as X-QWP-Request-Schema: true. Off by default; QwpWebSocketSender
    // turns it on unless schema_mode=off.
    private boolean isQwpRequestSchema;
    // Receive buffer (native memory)
    private long recvBufPtr;
    private int recvBufSize;
    private int recvPos;      // Write position
    private int recvReadPos;  // Read position
    // Raw X-QWP-Durable-Ack value from the 101 upgrade response, or null when
    // the server sent no such header. Reported in the durable-ack mismatch
    // error so an operator sees what the server answered.
    private String serverDurableAckEcho;
    // Set during upgrade response validation when the server echoed
    // X-QWP-Durable-Ack with the token DurableAckTiers.expectedConfirmToken
    // expects for the requested set (the set itself, or "enabled" for a
    // legacy request). Tells the sender it landed on a server that will emit
    // the requested ack frames, so its store-and-forward path can rely on
    // durable-ack-driven trim. Absence (after requesting tiers via
    // setQwpDurableAckTiers) is the early-fail signal.
    private boolean serverDurableAckEnabled;
    private boolean isServerQwpSchemaEnabled;
    // Set by closeTraffic(), possibly from another thread, and cleared only by disconnect().
    private volatile boolean isTrafficClosed;
    // Server's hard cap on ingest QWP message payload bytes, extracted from
    // X-QWP-Max-Batch-Size on the 101 upgrade response. 0 when the server did
    // not advertise the header (older builds), in which case the sender falls
    // back to its locally configured budget.
    private int serverMaxBatchSize;
    // Zstd compression level the server actually applied for this connection,
    // extracted from the echoed X-QWP-Content-Encoding response header.
    // 0 means "no zstd" -- either the server picked raw, the header was absent
    // (older builds), or the value didn't match the "zstd;level=N" shape.
    // Non-zero values are clamped server-side to [1, 9] but we surface what
    // the wire said without re-clamping so a misconfigured server is observable.
    private int serverNegotiatedZstdLevel;
    private int serverQwpVersion = 1;
    // Structured X-QuestDB-Error-Code from the most recent rejected upgrade, or null when absent.
    private String upgradeRejectErrorCode;
    // Plain-text body of the most recent rejected upgrade, sanitized for display, or null when the response
    // carried none or it had not fully arrived with the headers. QuestDB explains some refusals there, such
    // as a refused owned_by. Reset to null on every upgrade() invocation.
    private String upgradeRejectReason;
    private String upgradeRejectRole;
    // WWW-Authenticate value(s) from the most recent rejected upgrade, joined with ", " when the server sent
    // several, or null when absent. Lets a 401 carrying "Bearer error=insufficient_scope" be told apart from an
    // expired token, so a dynamic credential is refreshed only when a new token can help. Reset to null on every
    // upgrade() invocation.
    private String upgradeRejectWwwAuthenticate;
    // Server-advertised zone identifier from the most recent rejected upgrade,
    // captured from the X-QuestDB-Zone response header on a 421. Null when the
    // header was absent or empty. Per failover.md §5 servers SHOULD emit this
    // on every 421 reject so a client can record the host's zone tier without
    // a successful upgrade. Reset to null on every upgrade() invocation.
    private String upgradeRejectZone;
    private int upgradeStatusCode;
    private boolean upgraded;

    public WebSocketClient(HttpClientConfiguration configuration, SocketFactory socketFactory) {
        this.nf = configuration.getNetworkFacade();
        this.socket = socketFactory.newInstance(nf, LOG);
        this.defaultTimeout = configuration.getTimeout();
        this.connectTimeoutMillis = configuration.getConnectTimeout();
        this.configuredHttpHeaderCapacity = Math.min(
                configuration.getInitialRequestBufferSize(),
                configuration.getResponseBufferSize()
        );

        int sendBufSize = Math.max(configuration.getInitialRequestBufferSize(), DEFAULT_SEND_BUFFER_SIZE);
        int maxSendBufSize = Math.max(configuration.getMaximumRequestBufferSize(), sendBufSize);
        WebSocketSendBuffer sendBuf = null;
        WebSocketSendBuffer controlBuf = null;
        try {
            sendBuf = new WebSocketSendBuffer(sendBufSize, maxSendBufSize);
            // Control frames (ping/pong/close) have max 125-byte payload + 14-byte header.
            // This dedicated buffer prevents sendPongFrame from clobbering an in-progress
            // frame being built in the main sendBuffer.
            controlBuf = new WebSocketSendBuffer(256, 256);

            this.recvBufSize = Math.max(configuration.getResponseBufferSize(), DEFAULT_RECV_BUFFER_SIZE);
            this.maxRecvBufSize = Math.max(configuration.getMaximumResponseBufferSize(), recvBufSize);
            this.recvBufPtr = Unsafe.malloc(recvBufSize, MemoryTag.NATIVE_DEFAULT);

            this.sendBuffer = sendBuf;
            this.controlFrameBuffer = controlBuf;
            this.recvPos = 0;
            this.recvReadPos = 0;

            this.frameParser = new WebSocketFrameParser();
            this.rnd = new SecureRnd();
            this.upgraded = false;
            this.closed.set(false);

            this.doorbell = Net.doorbellCreate();
            if (doorbell < 0) {
                throw new HttpClientException("could not create doorbell [errno=").put(nf.errno()).put(']');
            }
        } catch (Throwable t) {
            closeDoorbell();
            if (recvBufPtr != 0) {
                Unsafe.free(recvBufPtr, recvBufSize, MemoryTag.NATIVE_DEFAULT);
                recvBufPtr = 0;
            }
            Misc.free(controlBuf);
            Misc.free(sendBuf);
            Misc.free(socket);
            throw t;
        }
    }

    /**
     * Returns the {@code X-QWP-Owned-By} encoding of an owner name: its UTF-8 bytes, the RFC 3986 unreserved
     * characters as they are and every other byte as {@code %XX} with upper-case hex digits. That keeps a
     * name outside ASCII intact through proxies, and it is the canonical form the server echoes the accepted
     * owner in, so the echo can be compared to what was sent.
     */
    public static String encodeOwnedBy(String ownedBy) {
        final byte[] utf8 = ownedBy.getBytes(StandardCharsets.UTF_8);
        final StringBuilder sb = new StringBuilder(utf8.length);
        for (byte b : utf8) {
            if (isUnreservedByte(b)) {
                sb.append((char) b);
            } else {
                sb.append('%')
                        .append(PERCENT_ENCODING_HEX_DIGITS[(b >> 4) & 0xF])
                        .append(PERCENT_ENCODING_HEX_DIGITS[b & 0xF]);
            }
        }
        return sb.toString();
    }

    /**
     * Appends one binary frame to the send batch, back to back with any frame
     * already appended. Nothing reaches the wire until {@link #batchFlush()}.
     * Grows the send buffer if the frame does not fit; a caller bounding the
     * batch checks {@link #batchByteCap()} first. The batch shares the send
     * buffer with {@link #sendBinary}, so do not interleave the two.
     */
    public void batchAppendBinary(long dataPtr, int length) {
        checkConnected();
        sendBuffer.appendMaskedBinaryFrame(dataPtr, length);
    }

    /**
     * Byte budget for one send batch: the default send buffer size, fixed for
     * the connection. It does not follow the buffer's capacity, which only
     * grows, so one large frame cannot widen every later batch.
     */
    public int batchByteCap() {
        return DEFAULT_SEND_BUFFER_SIZE;
    }

    /**
     * Writes every frame appended since the last flush with one send. No-op
     * when nothing was appended. The batch is empty afterwards, even on failure.
     */
    public void batchFlush() {
        int len = sendBuffer.getWritePos();
        if (len > 0) {
            try {
                doSend(sendBuffer.getBufferPtr(), len, defaultTimeout);
            } finally {
                sendBuffer.reset();
            }
        }
    }

    @Override
    public void close() {
        // CAS gate: exactly one closer runs the teardown below. Closers can be
        // the owner thread, the I/O thread's exit path, or a stale duplicate
        // reference (see CursorWebSocketSendLoop) -- a bare volatile
        // check-then-act here would let two concurrent closers both enter and
        // double-run disconnect()/Unsafe.free (native double-free).
        if (closed.compareAndSet(false, true)) {

            // Try to send close frame
            if (upgraded && !socket.isClosed()) {
                try {
                    sendCloseFrame(WebSocketCloseCode.NORMAL_CLOSURE, null, 1000);
                } catch (Exception e) {
                    // Ignore errors during close
                }
            }

            disconnect0();
            sendBuffer.close();
            controlFrameBuffer.close();

            if (fragmentBufPtr != 0) {
                Unsafe.free(fragmentBufPtr, fragmentBufSize, MemoryTag.NATIVE_DEFAULT);
                fragmentBufPtr = 0;
            }

            if (recvBufPtr != 0) {
                Unsafe.free(recvBufPtr, recvBufSize, MemoryTag.NATIVE_DEFAULT);
                recvBufPtr = 0;
            }
            closeDoorbell();
        }
    }

    /**
     * Shuts down socket traffic without releasing the descriptor or freeing
     * buffers that a concurrent I/O worker may still access. The owner must
     * call {@link #close()} after joining the worker to complete cleanup.
     * <p>
     * The client remembers the call: a {@link #connect} that has no socket
     * yet, or not a connected one, fails when it gets there, and so does every
     * later one until {@link #disconnect()}.
     */
    public void closeTraffic() {
        // Before the shutdown, which does nothing without a socket and may throw.
        isTrafficClosed = true;
        socket.closeTraffic();
    }

    /**
     * Connects to a WebSocket server.
     *
     * @param host the server hostname
     * @param port the server port
     */
    public void connect(CharSequence host, int port) {
        if (closed.get()) {
            throw new HttpClientException("WebSocket client is closed");
        }

        // Close existing connection if connecting to different host:port
        if (this.host != null && (!Chars.equalsIgnoreCaseNc(host, this.host) || this.port != port)) {
            disconnect0();
        }

        if (socket.isClosed()) {
            doConnect(host, port);
        }

        this.host = host;
        this.port = port;
    }

    /**
     * Disconnects the socket without closing the client.
     * The client can be reconnected by calling connect() again, also after
     * {@link #closeTraffic()}.
     * <p>
     * This method is NOT thread-safe. Only call it when no other thread
     * is using this client (e.g., after the I/O thread has stopped).
     */
    public void disconnect() {
        disconnect0();
        isTrafficClosed = false;
    }

    /**
     * Returns the connected host.
     */
    public CharSequence getHost() {
        return host;
    }

    /**
     * Returns the connected port.
     */
    public int getPort() {
        return port;
    }

    /**
     * Gets the send buffer for building WebSocket frames.
     * <p>
     * Usage:
     * <pre>
     * WebSocketSendBuffer buf = client.getSendBuffer();
     * buf.beginBinaryFrame();
     * buf.putLong(data);
     * WebSocketSendBuffer.FrameInfo frame = buf.endBinaryFrame();
     * client.sendFrame(frame, timeout);
     * buf.reset();
     * </pre>
     */
    public WebSocketSendBuffer getSendBuffer() {
        return sendBuffer;
    }

    /**
     * Raw {@code X-QWP-Durable-Ack} value from the most recent 101 upgrade
     * response, trimmed, or null when the server sent no such header.
     * Meaningful only after {@link #upgrade} returns.
     */
    public String getServerDurableAckEcho() {
        return serverDurableAckEcho;
    }

    /**
     * Server-advertised hard cap on QWP ingest payload bytes, taken from the
     * {@code X-QWP-Max-Batch-Size} response header on the 101 upgrade. Returns
     * {@code 0} when the server did not advertise the header, in which case
     * the caller must fall back to its own configured budget.
     */
    public int getServerMaxBatchSize() {
        return serverMaxBatchSize;
    }

    /**
     * Zstd level the server actually applied for this connection, parsed
     * from the echoed {@code X-QWP-Content-Encoding} response header.
     * <p>
     * Returns {@code 0} when the server picked raw transport (no compression),
     * the header was absent (older servers), or the value did not match the
     * {@code zstd;level=N} shape. Non-zero values are returned as the server
     * wrote them on the wire; this client does not re-clamp to {@code [1, 9]}
     * so a misconfigured server is observable rather than silently smoothed
     * over.
     * <p>
     * Useful for diagnostics and for tests that pin operator-side overrides
     * (see {@code qwp.egress.compression.force.level}) -- the level the
     * client requested via {@link #setQwpAcceptEncoding} is what it asked
     * for; this is what it actually got.
     */
    public int getServerNegotiatedZstdLevel() {
        return serverNegotiatedZstdLevel;
    }

    /**
     * Returns the QWP version selected by the server during the upgrade handshake.
     */
    public int getServerQwpVersion() {
        return serverQwpVersion;
    }

    /**
     * Structured error code from {@code X-QuestDB-Error-Code} on the most recent rejected upgrade,
     * or null when no such header was present.
     */
    public String getUpgradeRejectErrorCode() {
        return upgradeRejectErrorCode;
    }

    /**
     * Plain-text body of the most recent rejected upgrade, sanitized for display, or null when the response
     * carried none, or it had not fully arrived with the headers. QuestDB explains some refusals there, such
     * as an {@code owned_by} the principal may not name.
     */
    public String getUpgradeRejectReason() {
        return upgradeRejectReason;
    }

    /**
     * Role from {@code X-QuestDB-Role} on the most recent rejected upgrade,
     * or null when no such header was present.
     */
    public String getUpgradeRejectRole() {
        return upgradeRejectRole;
    }

    /**
     * {@code WWW-Authenticate} value(s) on the most recent rejected upgrade, joined with {@code ", "} when the
     * server sent several, or null when absent.
     */
    public String getUpgradeRejectWwwAuthenticate() {
        return upgradeRejectWwwAuthenticate;
    }

    /**
     * Zone identifier from {@code X-QuestDB-Zone} on the most recent rejected
     * upgrade, or null when the header was absent or empty (after trimming).
     * Per {@code failover.md} §5 this is the upgrade-time companion to
     * {@code SERVER_INFO.zone_id} so a client can classify a host's zone tier
     * even when the upgrade did not succeed.
     */
    public String getUpgradeRejectZone() {
        return upgradeRejectZone;
    }

    /**
     * HTTP status code from the most recent rejected upgrade, or 0 if no
     * upgrade rejection has been observed yet.
     */
    public int getUpgradeStatusCode() {
        return upgradeStatusCode;
    }

    /**
     * Returns whether the WebSocket is connected and upgraded.
     */
    public boolean isConnected() {
        return upgraded && !closed.get() && !socket.isClosed();
    }

    /**
     * Returns true when the server granted the requested durable-ack tier set:
     * the 101 upgrade response carried {@code X-QWP-Durable-Ack} with the
     * token {@link DurableAckTiers#expectedConfirmToken} expects (the
     * requested set, such as {@code local} or {@code local,replicated}, or
     * {@code enabled} for a legacy request). Meaningful only after
     * {@link #upgrade} returns; always false when no tier was requested via
     * {@link #setQwpDurableAckTiers}.
     */
    public boolean isServerDurableAckEnabled() {
        return serverDurableAckEnabled;
    }

    /** Returns whether a requested schema extension was confirmed by this connection. */
    public boolean isQwpSchemaEnabled() {
        return isServerQwpSchemaEnabled;
    }

    /**
     * Receives and processes WebSocket frames.
     *
     * @param handler frame handler callback
     * @param timeout timeout in milliseconds
     * @return true if a frame was received, false on timeout
     */
    public boolean receiveFrame(WebSocketFrameHandler handler, int timeout) {
        checkConnected();

        // First, try to parse any data already in buffer
        int result = tryParseFrame(handler);
        if (result != PARSE_NEED_MORE) {
            return result == PARSE_OK;
        }

        // Need more data
        long startTime = System.nanoTime();
        while (true) {
            int remainingTimeout = remainingTime(timeout, startTime);
            if (remainingTimeout <= 0) {
                return false; // Timeout
            }

            // Ensure buffer has space
            compactRecvBuffer();
            if (recvPos >= recvBufSize - 1024) {
                growRecvBuffer();
            }

            int bytesRead = recvOrTimeout(recvBufPtr + recvPos, recvBufSize - recvPos, remainingTimeout);
            if (bytesRead <= 0) {
                return false; // Timeout
            }
            recvPos += bytesRead;

            result = tryParseFrame(handler);
            if (result != PARSE_NEED_MORE) {
                return result == PARSE_OK;
            }
        }
    }

    /**
     * Sends binary data as a WebSocket binary frame.
     *
     * @param dataPtr pointer to data
     * @param length  data length
     * @param timeout timeout in milliseconds
     */
    public void sendBinary(long dataPtr, int length, int timeout) {
        checkConnected();
        sendBuffer.reset();
        sendBuffer.beginFrame();
        sendBuffer.putBlockOfBytes(dataPtr, length);
        WebSocketSendBuffer.FrameInfo frame = sendBuffer.endBinaryFrame();
        doSend(sendBuffer.getBufferPtr() + frame.offset, frame.length, timeout);
        sendBuffer.reset();
    }

    /**
     * Sends a small caller-owned byte array as one binary message with the same
     * timeout as data frames.
     */
    public void sendBinary(byte[] data) {
        checkConnected();
        sendBuffer.reset();
        sendBuffer.beginFrame();
        for (byte b : data) {
            sendBuffer.putByte(b);
        }
        WebSocketSendBuffer.FrameInfo frame = sendBuffer.endBinaryFrame();
        doSend(sendBuffer.getBufferPtr() + frame.offset, frame.length, defaultTimeout);
        sendBuffer.reset();
    }

    /**
     * Sends two native-memory slices as one WebSocket binary frame. The slices
     * are copied directly into the WebSocket send buffer and masked there, so a
     * caller assembling a small protocol prefix around a large immutable body
     * does not need a second contiguous staging buffer.
     *
     * @param firstPtr     pointer to the first payload slice
     * @param firstLength  first payload-slice length
     * @param secondPtr    pointer to the second payload slice
     * @param secondLength second payload-slice length
     * @param timeout      timeout in milliseconds
     */
    public void sendBinary(
            long firstPtr,
            int firstLength,
            long secondPtr,
            int secondLength,
            int timeout
    ) {
        checkConnected();
        sendBuffer.reset();
        sendBuffer.beginFrame();
        sendBuffer.putBlockOfBytes(firstPtr, firstLength);
        sendBuffer.putBlockOfBytes(secondPtr, secondLength);
        WebSocketSendBuffer.FrameInfo frame = sendBuffer.endBinaryFrame();
        doSend(sendBuffer.getBufferPtr() + frame.offset, frame.length, timeout);
        sendBuffer.reset();
    }

    /**
     * Sends binary data with default timeout.
     */
    public void sendBinary(long dataPtr, int length) {
        sendBinary(dataPtr, length, defaultTimeout);
    }

    /**
     * Sends two native-memory slices as one binary frame with the default timeout.
     */
    public void sendBinary(long firstPtr, int firstLength, long secondPtr, int secondLength) {
        sendBinary(firstPtr, firstLength, secondPtr, secondLength, defaultTimeout);
    }

    /**
     * Sends a close frame.
     */
    public void sendCloseFrame(int code, String reason, int timeout) {
        controlFrameBuffer.reset();
        WebSocketSendBuffer.FrameInfo frame = controlFrameBuffer.writeCloseFrame(code, reason);
        try {
            doSend(controlFrameBuffer.getBufferPtr() + frame.offset, frame.length, timeout);
        } finally {
            controlFrameBuffer.reset();
        }
    }

    /**
     * Sends a ping frame with the same timeout as data frames.
     */
    public void sendPing() {
        checkConnected();
        controlFrameBuffer.reset();
        WebSocketSendBuffer.FrameInfo frame = controlFrameBuffer.writePingFrame();
        try {
            doSend(controlFrameBuffer.getBufferPtr() + frame.offset, frame.length, defaultTimeout);
        } finally {
            controlFrameBuffer.reset();
        }
    }

    /**
     * Overrides the TCP connect timeout (milliseconds) for subsequent
     * {@link #connect} calls. {@code <= 0} disables the application-level
     * timeout and falls back to the OS connect timeout. Must be called before
     * {@link #connect}.
     */
    public void setConnectTimeout(int connectTimeoutMillis) {
        this.connectTimeoutMillis = connectTimeoutMillis;
    }

    /**
     * Sets the value sent as the {@code X-QWP-Accept-Encoding} upgrade header,
     * e.g. {@code "zstd;level=1,raw"}. Pass {@code null} to omit the header
     * entirely (server ships uncompressed batches). Must be called before
     * {@link #upgrade}.
     */
    public void setQwpAcceptEncoding(String acceptEncoding) {
        this.qwpAcceptEncoding = acceptEncoding;
    }

    /**
     * Sets the QWP client identifier sent in the X-QWP-Client-Id upgrade header.
     */
    public void setQwpClientId(String clientId) {
        this.qwpClientId = clientId;
    }

    /**
     * Sets the client's preferred per-batch row cap, sent in the
     * {@code X-QWP-Max-Batch-Rows} upgrade header. {@code 0} (the default)
     * omits the header entirely and the server uses its own cap. Positive
     * values ask the server to flush batches sooner (lower time-to-first-row
     * for streaming consumers, at the cost of more per-batch overhead); the
     * server clamps down to its own maximum.
     */
    public void setQwpMaxBatchRows(int maxBatchRows) {
        this.qwpMaxBatchRows = maxBatchRows;
    }

    /**
     * Sets the maximum QWP version this client supports, sent in the X-QWP-Max-Version upgrade header.
     */
    public void setQwpMaxVersion(int maxVersion) {
        this.qwpMaxVersion = maxVersion;
    }

    /**
     * Names the owner of the tables and columns the connection auto-creates, sent in the
     * {@code X-QWP-Owned-By} upgrade header, see {@link #encodeOwnedBy}. The upgrade fails with a
     * {@link WebSocketUpgradeException} unless the server echoes it, as a server that does not support the
     * header ignores it. {@code null} (the default) omits the header. Must be called before {@link #upgrade}.
     */
    public void setQwpOwnedBy(String ownedBy) {
        this.qwpOwnedBy = ownedBy;
        this.qwpOwnedByHeaderValue = ownedBy == null ? null : encodeOwnedBy(ownedBy);
    }

    /**
     * Sets the requested durable-ack tier set ({@link DurableAckTiers}
     * bitmask) for the opt-in X-QWP-Request-Durable-Ack upgrade header. When
     * granted, the server emits STATUS_DURABLE_ACK frames (replicated tier)
     * and/or STATUS_LOCAL_DURABLE_ACK frames (local tier) as commits reach
     * the corresponding durability frontier.
     */
    public void setQwpDurableAckTiers(int tiers) {
        this.qwpDurableAckTiers = tiers;
    }

    /**
     * Enables Seam 2 managed QWP upgrade binding headers ({@code X-QWP-Managed-Format: mc/1} and
     * {@code X-QWP-Managed-Binding}) and strict HTTP 101 echo verification before any application
     * bytes are transmitted. Rejects misconfigured HTTP header capacity (&lt; 16 KiB) rather than
     * silently truncating or stripping the binding.
     */
    public void setQwpManagedBinding(ManagedBinding binding) {
        if (binding != null) {
            if (configuredHttpHeaderCapacity < ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES
                    || recvBufSize < ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES) {
                throw new QwpManagedHandshakeRefusedException(
                        0,
                        "unsupported_configuration",
                        null,
                        false,
                        "managed QWP requires HTTP header buffer capacity >= "
                                + ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES
                                + " bytes [configured=" + configuredHttpHeaderCapacity + ']'
                );
            }
            if (binding.base64UrlBinding().length() > ManagedBinding.MAX_BINDING_HEADER_BYTES) {
                throw new QwpManagedHandshakeRefusedException(
                        0,
                        "message_too_large",
                        null,
                        false,
                        "X-QWP-Managed-Binding exceeds " + ManagedBinding.MAX_BINDING_HEADER_BYTES + " bytes"
                );
            }
        }
        this.qwpManagedBinding = binding;
    }

    /**
     * Overrides the TLS peer hostname used for SNI and certificate hostname verification
     * (e.g., {@code binding.tlsIdentity()} when connecting by IP or reused endpoint).
     * Pass {@code null} to verify against the dial {@code host}.
     */
    public void setTlsPeerName(String tlsPeerName) {
        this.tlsPeerName = tlsPeerName;
    }

    /**
     * Requests schema control support on subsequent WebSocket upgrades. There is
     * no way to turn the request off again.
     */
    public void requestQwpSchema() {
        this.isQwpRequestSchema = true;
    }

    /**
     * Non-blocking attempt to receive a WebSocket frame.
     * Returns immediately if no complete frame is available.
     *
     * @param handler frame handler callback
     * @return true if a frame was received, false if no data available
     */
    public boolean tryReceiveFrame(WebSocketFrameHandler handler) {
        checkConnected();

        // First, try to parse any data already in buffer
        int result = tryParseFrame(handler);
        if (result != PARSE_NEED_MORE) {
            return result == PARSE_OK;
        }

        if (recvDrained) {
            // The last recv found nothing and nothing has been sent or waited
            // for since: a repeat recv would be another EAGAIN. Bytes that land
            // meanwhile end the next awaitReadableOrWake at once (level-triggered).
            return false;
        }

        // Try one non-blocking recv
        compactRecvBuffer();
        if (recvPos >= recvBufSize - 1024) {
            growRecvBuffer();
        }

        int n = socket.recv(recvBufPtr + recvPos, recvBufSize - recvPos);
        if (n < 0) {
            throw new HttpClientException("peer disconnect [errno=").put(nf.errno()).put(']');
        }
        if (n == 0) {
            recvDrained = true;
            return false; // No data available
        }
        recvPos += n;

        // Try to parse again
        result = tryParseFrame(handler);
        return result == PARSE_OK;
    }

    /**
     * Performs WebSocket upgrade handshake.
     *
     * @param path                the WebSocket endpoint path (e.g., "/ws")
     * @param timeout             timeout in milliseconds
     * @param authorizationHeader the Authorization header value (e.g., "Basic ..."), or null
     */
    public void upgrade(CharSequence path, int timeout, CharSequence authorizationHeader) {
        if (closed.get()) {
            throw new HttpClientException("WebSocket client is closed");
        }
        if (socket.isClosed()) {
            throw new HttpClientException("Not connected");
        }
        if (upgraded) {
            return; // Already upgraded
        }
        upgradeRejectErrorCode = null;
        upgradeRejectReason = null;
        upgradeRejectRole = null;
        upgradeRejectWwwAuthenticate = null;
        upgradeRejectZone = null;
        upgradeStatusCode = 0;
        isServerQwpSchemaEnabled = false;

        if (qwpManagedBinding != null) {
            if (configuredHttpHeaderCapacity < ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES) {
                throw new QwpManagedHandshakeRefusedException(
                        0,
                        "unsupported_configuration",
                        null,
                        false,
                        "managed QWP requires HTTP header capacity >= " + ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES
                );
            }
            if (qwpDurableAckTiers != (DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE)) {
                throw new QwpManagedHandshakeRefusedException(
                        0,
                        "unsupported_configuration",
                        "durable_ack",
                        false,
                        "managed QWP requires X-QWP-Request-Durable-Ack: true"
                );
            }
        }

        // Generate random key
        byte[] keyBytes = new byte[16];
        for (int i = 0; i < 16; i++) {
            keyBytes[i] = (byte) rnd.nextInt();
        }
        handshakeKey = Base64.getEncoder().encodeToString(keyBytes);

        // Build upgrade request
        sendBuffer.reset();
        sendBuffer.putAscii("GET ");
        sendBuffer.putAscii(path);
        sendBuffer.putAscii(" HTTP/1.1\r\n");
        sendBuffer.putAscii("Host: ");
        sendBuffer.putAscii(host);
        if ((socket.supportsTls() && port != 443) || (!socket.supportsTls() && port != 80)) {
            sendBuffer.putAscii(":");
            sendBuffer.putAscii(Integer.toString(port));
        }
        sendBuffer.putAscii("\r\n");
        sendBuffer.putAscii("Upgrade: websocket\r\n");
        sendBuffer.putAscii("Connection: Upgrade\r\n");
        sendBuffer.putAscii("Sec-WebSocket-Key: ");
        sendBuffer.putAscii(handshakeKey);
        sendBuffer.putAscii("\r\n");
        sendBuffer.putAscii("Sec-WebSocket-Version: 13\r\n");
        sendBuffer.putAscii("X-QWP-Max-Version: ");
        sendBuffer.putAscii(Integer.toString(qwpMaxVersion));
        sendBuffer.putAscii("\r\n");
        if (qwpClientId != null) {
            sendBuffer.putAscii("X-QWP-Client-Id: ");
            sendBuffer.putAscii(qwpClientId);
            sendBuffer.putAscii("\r\n");
        }
        if (qwpAcceptEncoding != null) {
            sendBuffer.putAscii("X-QWP-Accept-Encoding: ");
            sendBuffer.putAscii(qwpAcceptEncoding);
            sendBuffer.putAscii("\r\n");
        }
        if (qwpMaxBatchRows > 0) {
            sendBuffer.putAscii("X-QWP-Max-Batch-Rows: ");
            sendBuffer.putAscii(Integer.toString(qwpMaxBatchRows));
            sendBuffer.putAscii("\r\n");
        }
        if (qwpDurableAckTiers != DurableAckTiers.NONE) {
            sendBuffer.putAscii("X-QWP-Request-Durable-Ack: ");
            sendBuffer.putAscii(DurableAckTiers.requestHeaderValue(qwpDurableAckTiers));
            sendBuffer.putAscii("\r\n");
        }
        if (isQwpRequestSchema) {
            sendBuffer.putAscii("X-QWP-Request-Schema: true\r\n");
        }
        if (qwpOwnedByHeaderValue != null) {
            sendBuffer.putAscii("X-QWP-Owned-By: ");
            sendBuffer.putAscii(qwpOwnedByHeaderValue);
            sendBuffer.putAscii("\r\n");
        }
        if (qwpManagedBinding != null) {
            sendBuffer.putAscii("X-QWP-Managed-Format: ");
            sendBuffer.putAscii(StrictMc1Json.FORMAT_MC1);
            sendBuffer.putAscii("\r\n");
            sendBuffer.putAscii("X-QWP-Managed-Binding: ");
            sendBuffer.putAscii(qwpManagedBinding.base64UrlBinding());
            sendBuffer.putAscii("\r\n");
        }
        if (authorizationHeader != null) {
            sendBuffer.putAscii("Authorization: ");
            sendBuffer.putAscii(authorizationHeader);
            sendBuffer.putAscii("\r\n");
        }
        sendBuffer.putAscii("\r\n");

        // Send request
        long startTime = System.nanoTime();
        doSend(sendBuffer.getBufferPtr(), sendBuffer.getWritePos(), timeout);

        // Read response
        int remainingTimeout = getRemainingTimeOrThrow(timeout, startTime);
        readUpgradeResponse(remainingTimeout);

        upgraded = true;
        sendBuffer.reset();
        if (LOG.isDebugEnabled()) {
            LOG.debug("WebSocket upgraded [path={}]", path);
        }
    }

    /**
     * Performs upgrade with default timeout and authorization header.
     */
    public void upgrade(CharSequence path, CharSequence authorizationHeader) {
        upgrade(path, defaultTimeout, authorizationHeader);
    }

    private static String computeAcceptKey(String key) {
        MessageDigest sha1 = SHA1_DIGEST.get();
        sha1.reset();
        for (int i = 0, n = key.length(); i < n; i++) {
            sha1.update((byte) key.charAt(i));
        }
        sha1.update(WEBSOCKET_GUID_BYTES);
        return Base64.getEncoder().encodeToString(sha1.digest());
    }

    private static boolean excludesHeaderValue(String response, String headerName, String expectedValue, boolean ignoreValueCase) {
        int headerLen = headerName.length();
        int responseLen = response.length();
        for (int i = 0; i <= responseLen - headerLen; i++) {
            if (response.regionMatches(true, i, headerName, 0, headerLen)) {
                int valueStart = i + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String actualValue = response.substring(valueStart, lineEnd).trim();
                return ignoreValueCase ? !actualValue.equalsIgnoreCase(expectedValue) : !actualValue.equals(expectedValue);
            }
        }
        return true;
    }

    private static String extractUniqueHeaderValue(String response, String headerName) {
        String value = null;
        int lineStart = response.indexOf("\r\n") + 2; // skip status line
        while (lineStart >= 2 && lineStart < response.length()) {
            int lineEnd = response.indexOf("\r\n", lineStart);
            if (lineEnd < 0 || lineEnd == lineStart) {
                break;
            }
            int colon = response.indexOf(':', lineStart);
            if (colon > lineStart && colon < lineEnd
                    && colon - lineStart == headerName.length() - 1
                    && response.regionMatches(true, lineStart, headerName, 0, headerName.length() - 1)) {
                if (value != null) {
                    throw new HttpClientException("Duplicate X-QWP-Schema header");
                }
                value = response.substring(colon + 1, lineEnd).trim();
            }
            lineStart = lineEnd + 2;
        }
        return value;
    }

    /**
     * Extracts the zstd level the server applied from the echoed
     * {@code X-QWP-Content-Encoding} response header. Returns 0 when the
     * header is absent (older servers, or the server picked raw transport)
     * or the value does not match the {@code zstd;level=N} shape. The
     * returned value is intentionally not re-clamped to {@code [1, 9]} so
     * a misconfigured server is observable from the client.
     */
    private static int extractContentEncodingZstdLevel(String response) {
        int headerLen = QWP_CONTENT_ENCODING_HEADER_NAME.length();
        int responseLen = response.length();
        for (int i = 0; i <= responseLen - headerLen; i++) {
            if (response.regionMatches(true, i, QWP_CONTENT_ENCODING_HEADER_NAME, 0, headerLen)) {
                int valueStart = i + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                // Expected shape: "zstd;level=N". Anything else -> 0 (treat as raw / unknown).
                int semi = value.indexOf(';');
                if (semi < 0) {
                    return 0;
                }
                if (!value.regionMatches(true, 0, "zstd", 0, 4) || semi != 4) {
                    return 0;
                }
                int eq = value.indexOf('=', semi + 1);
                if (eq < 0) {
                    return 0;
                }
                if (!value.regionMatches(true, semi + 1, "level", 0, 5) || eq != semi + 6) {
                    return 0;
                }
                try {
                    int parsed = Integer.parseInt(value.substring(eq + 1).trim());
                    return Math.max(parsed, 0);
                } catch (NumberFormatException e) {
                    return 0;
                }
            }
        }
        return 0;
    }

    private static String extractDurableAckEcho(String response) {
        int headerLen = QWP_DURABLE_ACK_HEADER_NAME.length();
        int responseLen = response.length();
        for (int i = 0; i <= responseLen - headerLen; i++) {
            if (response.regionMatches(true, i, QWP_DURABLE_ACK_HEADER_NAME, 0, headerLen)) {
                int valueStart = i + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                return response.substring(valueStart, lineEnd).trim();
            }
        }
        return null;
    }

    private static int extractMaxBatchSize(String response) {
        int headerLen = QWP_MAX_BATCH_SIZE_HEADER_NAME.length();
        int responseLen = response.length();
        for (int i = 0; i <= responseLen - headerLen; i++) {
            if (response.regionMatches(true, i, QWP_MAX_BATCH_SIZE_HEADER_NAME, 0, headerLen)) {
                int valueStart = i + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                try {
                    int parsed = Integer.parseInt(value);
                    return Math.max(parsed, 0);
                } catch (NumberFormatException e) {
                    return 0;
                }
            }
        }
        return 0;
    }

    private static int extractQwpVersion(String response) {
        int headerLen = QWP_VERSION_HEADER_NAME.length();
        int responseLen = response.length();
        for (int i = 0; i <= responseLen - headerLen; i++) {
            if (response.regionMatches(true, i, QWP_VERSION_HEADER_NAME, 0, headerLen)) {
                int valueStart = i + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                try {
                    return Integer.parseInt(value);
                } catch (NumberFormatException e) {
                    return 1;
                }
            }
        }
        return 1;
    }

    private static String extractRoleHeader(String response) {
        int headerLen = QUESTDB_ROLE_HEADER_NAME.length();
        int responseLen = response.length();
        int lineStart = response.indexOf("\r\n");
        while (lineStart >= 0 && lineStart + 2 + headerLen <= responseLen) {
            int hStart = lineStart + 2;
            if (response.regionMatches(true, hStart, QUESTDB_ROLE_HEADER_NAME, 0, headerLen)) {
                int valueStart = hStart + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                return value.isEmpty() ? null : value;
            }
            lineStart = response.indexOf("\r\n", hStart);
        }
        return null;
    }

    // Every value of the named header, joined with ", " (RFC 7230 section 3.2.2), or null when absent.
    private static String extractHeaderValues(String response, String headerName) {
        int headerLen = headerName.length();
        int responseLen = response.length();
        StringBuilder values = null;
        int lineStart = response.indexOf("\r\n");
        while (lineStart >= 0 && lineStart + 2 + headerLen <= responseLen) {
            int hStart = lineStart + 2;
            if (response.regionMatches(true, hStart, headerName, 0, headerLen)) {
                int valueStart = hStart + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                if (!value.isEmpty()) {
                    if (values == null) {
                        values = new StringBuilder(value);
                    } else {
                        values.append(", ").append(value);
                    }
                }
            }
            lineStart = response.indexOf("\r\n", hStart);
        }
        return values == null ? null : values.toString();
    }

    private static String extractZoneHeader(String response) {
        int headerLen = QUESTDB_ZONE_HEADER_NAME.length();
        int responseLen = response.length();
        int lineStart = response.indexOf("\r\n");
        while (lineStart >= 0 && lineStart + 2 + headerLen <= responseLen) {
            int hStart = lineStart + 2;
            if (response.regionMatches(true, hStart, QUESTDB_ZONE_HEADER_NAME, 0, headerLen)) {
                int valueStart = hStart + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                String value = response.substring(valueStart, lineEnd).trim();
                return value.isEmpty() ? null : value;
            }
            lineStart = response.indexOf("\r\n", hStart);
        }
        return null;
    }

    // RFC 3986 section 2.3
    private static boolean isUnreservedByte(byte b) {
        return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
                || b == '-' || b == '.' || b == '_' || b == '~';
    }

    private static int parseStatusCode(String statusLine) {
        int sp1 = statusLine.indexOf(' ');
        if (sp1 < 0 || sp1 + 4 > statusLine.length()) return 0;
        if (sp1 + 4 < statusLine.length()) {
            char afterCode = statusLine.charAt(sp1 + 4);
            if (afterCode != ' ' && afterCode != '\r' && afterCode != '\n') {
                return 0;
            }
        }
        int code = 0;
        for (int i = sp1 + 1; i < sp1 + 4; i++) {
            char c = statusLine.charAt(i);
            if (c < '0' || c > '9') return 0;
            code = code * 10 + (c - '0');
        }
        return code;
    }

    private static int remainingTime(int timeoutMillis, long startTimeNanos) {
        return timeoutMillis - (int) NANOSECONDS.toMillis(System.nanoTime() - startTimeNanos);
    }

    private void appendToFragmentBuffer(long payloadPtr, int payloadLen) {
        if (payloadLen == 0) {
            return;
        }
        long required = (long) fragmentBufPos + payloadLen;
        if (required > maxRecvBufSize) {
            throw new HttpClientException("WebSocket fragment buffer size exceeded maximum [required=")
                    .put(required)
                    .put(", max=")
                    .put(maxRecvBufSize)
                    .put(']');
        }
        if (fragmentBufPtr == 0) {
            fragmentBufSize = (int) Math.max(required, DEFAULT_RECV_BUFFER_SIZE);
            fragmentBufPtr = Unsafe.malloc(fragmentBufSize, MemoryTag.NATIVE_DEFAULT);
        } else if (required > fragmentBufSize) {
            int newSize = (int) Math.min(Math.max((long) fragmentBufSize * 2, required), maxRecvBufSize);
            fragmentBufPtr = Unsafe.realloc(fragmentBufPtr, fragmentBufSize, newSize, MemoryTag.NATIVE_DEFAULT);
            fragmentBufSize = newSize;
        }
        Vect.memmove(fragmentBufPtr + fragmentBufPos, payloadPtr, payloadLen);
        fragmentBufPos += payloadLen;
    }

    private void checkConnected() {
        if (closed.get()) {
            throw new HttpClientException("WebSocket client is closed");
        }
        if (!upgraded) {
            throw new HttpClientException("WebSocket not connected or upgraded");
        }
    }

    private void compactRecvBuffer() {
        if (recvReadPos > 0) {
            int remaining = recvPos - recvReadPos;
            // recvPos >= recvReadPos always holds here: a handler-initiated
            // close() (which zeroes recvPos under our feet) is caught in
            // tryParseFrame's tail before this method is reached. If this
            // assert fires, someone reintroduced a post-callback touch of
            // recv state on a closed/disconnected client.
            assert remaining >= 0 : "recv buffer positions out of order [recvPos=" + recvPos + ", recvReadPos=" + recvReadPos + ']';
            if (remaining > 0) {
                Vect.memmove(recvBufPtr, recvBufPtr + recvReadPos, remaining);
            }
            recvPos = remaining;
            recvReadPos = 0;
        }
    }

    private int dieIfNegative(int byteCount) {
        if (byteCount < 0) {
            throw new HttpClientException("peer disconnect [errno=").put(nf.errno()).put(']');
        }
        return byteCount;
    }

    // Unlike disconnect(), keeps a closeTraffic() in force.
    private void disconnect0() {
        Misc.free(socket);
        upgraded = false;
        isServerQwpSchemaEnabled = false;
        host = null;
        port = 0;
        recvPos = 0;
        recvReadPos = 0;
        resetFragmentState();
    }

    private void doConnect(CharSequence host, int port) {
        int fd = nf.socketTcp(true);
        if (fd < 0) {
            throw new HttpClientException("could not allocate a file descriptor [errno=").put(nf.errno()).put(']');
        }

        if (nf.setTcpNoDelay(fd, true) < 0) {
            LOG.info("could not disable Nagle's algorithm [fd={}, errno={}]", fd, nf.errno());
        }

        socket.of(fd);
        // closeTraffic() found no socket until now, and its shutdown of one that is not connected need not end the
        // connect.
        if (isTrafficClosed) {
            disconnect0();
            dieIfTrafficClosed();
        }
        nf.configureKeepAlive(fd);

        long addrInfo = nf.getAddrInfo(host, port);
        if (addrInfo == -1) {
            disconnect0();
            throw new HttpClientException("could not resolve host [host=").put(host).put(']');
        }
        if (isTrafficClosed) {
            nf.freeAddrInfo(addrInfo);
            disconnect0();
            dieIfTrafficClosed();
        }

        final int connectResult = connectTimeoutMillis > 0
                ? nf.connectAddrInfoTimeout(fd, addrInfo, connectTimeoutMillis)
                : nf.connectAddrInfo(fd, addrInfo);
        if (connectResult != 0) {
            int errno = nf.errno();
            nf.freeAddrInfo(addrInfo);
            disconnect0();
            if (connectResult == NetworkFacade.CONNECT_TIMEOUT) {
                throw new HttpClientException("connect timed out [host=").put(host)
                        .put(", port=").put(port)
                        .put(", timeout=").put(connectTimeoutMillis).put(']').flagAsTimeout();
            }
            throw new HttpClientException("could not connect [host=").put(host)
                    .put(", port=").put(port)
                    .put(", errno=").put(errno).put(']');
        }
        nf.freeAddrInfo(addrInfo);
        if (isTrafficClosed) {
            disconnect0();
            dieIfTrafficClosed();
        }

        if (nf.configureNonBlocking(fd) < 0) {
            int errno = nf.errno();
            disconnect0();
            throw new HttpClientException("could not configure non-blocking [fd=").put(fd)
                    .put(", errno=").put(errno).put(']');
        }

        // Register the fd with the event loop before the TLS handshake so the
        // handshake can park on socket readiness via ioWait() instead of
        // busy-spinning on the non-blocking socket.
        setupIoWait();

        if (socket.supportsTls()) {
            // Bound the TLS handshake by the connect budget (falling back to the
            // request timeout when connect_timeout is unset), so a peer that
            // completes TCP but stalls mid-handshake cannot hang or pin a CPU.
            final long tlsHandshakeStartNanos = System.nanoTime();
            final int tlsHandshakeBudgetMillis = connectTimeoutMillis > 0 ? connectTimeoutMillis : defaultTimeout;
            try {
                CharSequence peerIdentity = tlsPeerName != null ? tlsPeerName : host;
                socket.startTlsSession(peerIdentity, op -> ioWait(getRemainingTimeOrThrow(tlsHandshakeBudgetMillis, tlsHandshakeStartNanos), op));
            } catch (TlsSessionInitFailedException e) {
                int errno = nf.errno();
                disconnect0();
                throw new HttpClientException("could not start TLS session [fd=").put(fd)
                        .put(", error=").put(e.getFlyweightMessage())
                        .put(", errno=").put(errno).put(']');
            } catch (Throwable t) {
                // ioWait() throws a timeout-flagged HttpClientException when the
                // handshake budget is exhausted; any other error can also surface
                // mid-handshake. Disconnect so the fd and native buffers do not
                // leak, then propagate.
                disconnect0();
                throw t;
            }
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Connected to [host={}, port={}]", host, port);
        }
    }

    private void doSend(long ptr, int len, int timeout) {
        long startTime = System.nanoTime();
        recvDrained = false;
        // Send first, poll only on backpressure (mirrors recvOrDie): the
        // socket is non-blocking, and a pre-send ioWait would cost an
        // epoll_ctl + epoll_wait per frame even when it is writable.
        while (len > 0) {
            int sent = dieIfNegative(socket.send(ptr, len));
            while (socket.wantsTlsWrite()) {
                int remainingTimeout = getRemainingTimeOrThrow(timeout, startTime);
                ioWait(remainingTimeout, IOOperation.WRITE);
                dieIfNegative(socket.tlsIO(Socket.WRITE_FLAG));
            }
            if (sent > 0) {
                ptr += sent;
                len -= sent;
            } else {
                // send returned ERETRY (0): socket full, park until writable
                int remainingTimeout = getRemainingTimeOrThrow(timeout, startTime);
                ioWait(remainingTimeout, IOOperation.WRITE);
            }
        }
    }

    // The plain-text body of a rejected upgrade, sanitized for display, when the bytes received with the
    // headers hold all of it, or null. Best effort: it waits for no more bytes, and a body that is not
    // text/plain with a Content-Length, such as a chunked one or a proxy's HTML page, yields none.
    private String extractRejectReason(String response, int headerEnd) {
        final String contentType = extractHeaderValues(response, "Content-Type:");
        final String contentLength = extractHeaderValues(response, "Content-Length:");
        if (contentType == null || contentLength == null
                || !contentType.regionMatches(true, 0, "text/plain", 0, "text/plain".length())) {
            return null;
        }
        final int length;
        try {
            length = Integer.parseInt(contentLength);
        } catch (NumberFormatException e) {
            return null;
        }
        if (length <= 0 || length > recvPos - headerEnd) {
            return null;
        }
        final int n = Math.min(length, MAX_REJECT_REASON_BYTES);
        final byte[] bytes = new byte[n];
        for (int i = 0; i < n; i++) {
            bytes[i] = Unsafe.getUnsafe().getByte(recvBufPtr + headerEnd + i);
        }
        final String reason = new String(bytes, StandardCharsets.UTF_8).trim();
        return reason.isEmpty() ? null : CredentialRedaction.sanitizeErrorText(reason);
    }

    private int findHeaderEnd() {
        // Look for \r\n\r\n
        for (int i = 0; i < recvPos - 3; i++) {
            if (Unsafe.getUnsafe().getByte(recvBufPtr + i) == '\r' &&
                    Unsafe.getUnsafe().getByte(recvBufPtr + i + 1) == '\n' &&
                    Unsafe.getUnsafe().getByte(recvBufPtr + i + 2) == '\r' &&
                    Unsafe.getUnsafe().getByte(recvBufPtr + i + 3) == '\n') {
                return i + 4;
            }
        }
        return -1;
    }

    private int getRemainingTimeOrThrow(int timeoutMillis, long startTimeNanos) {
        int remaining = remainingTime(timeoutMillis, startTimeNanos);
        if (remaining <= 0) {
            throw new HttpClientException("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
        return remaining;
    }

    private void growRecvBuffer() {
        int newSize = (int) Math.min((long) recvBufSize * 2, maxRecvBufSize);
        if (newSize >= maxRecvBufSize) {
            if (recvBufSize >= maxRecvBufSize) {
                throw new HttpClientException("WebSocket receive buffer size exceeded maximum [current=")
                        .put(recvBufSize)
                        .put(", max=")
                        .put(maxRecvBufSize)
                        .put(']');
            }
            newSize = maxRecvBufSize;
        }
        recvBufPtr = Unsafe.realloc(recvBufPtr, recvBufSize, newSize, MemoryTag.NATIVE_DEFAULT);
        recvBufSize = newSize;
    }

    private void readUpgradeResponse(int timeout) {
        // Read HTTP response into receive buffer
        long startTime = System.nanoTime();

        while (true) {
            int remainingTimeout = getRemainingTimeOrThrow(timeout, startTime);
            int bytesRead = recvOrDie(recvBufPtr + recvPos, recvBufSize - recvPos, remainingTimeout);
            if (bytesRead > 0) {
                recvPos += bytesRead;
            }

            // Check for end of headers (\r\n\r\n)
            int headerEnd = findHeaderEnd();
            if (headerEnd > 0) {
                validateUpgradeResponse(headerEnd);
                // Compact buffer - move remaining data to start
                int remaining = recvPos - headerEnd;
                if (remaining > 0) {
                    Vect.memmove(recvBufPtr, recvBufPtr + headerEnd, remaining);
                }
                recvPos = remaining;
                recvReadPos = 0;
                return;
            }

            if (recvPos >= recvBufSize) {
                throw new HttpClientException("HTTP response too large");
            }
        }
    }

    private int recvOrDie(long ptr, int len, int timeout) {
        long startTime = System.nanoTime();
        int n = dieIfNegative(socket.recv(ptr, len));
        if (n == 0) {
            ioWait(getRemainingTimeOrThrow(timeout, startTime), IOOperation.READ);
            n = dieIfNegative(socket.recv(ptr, len));
        }
        return n;
    }

    private int recvOrTimeout(long ptr, int len, int timeout) {
        int n = socket.recv(ptr, len);
        if (n < 0) {
            throw new HttpClientException("peer disconnect [errno=").put(nf.errno()).put(']');
        }
        if (n == 0) {
            try {
                ioWait(timeout, IOOperation.READ);
            } catch (HttpClientException e) {
                if (!e.isTimeout()) {
                    throw e;
                }
                return 0;
            }
            n = socket.recv(ptr, len);
            if (n < 0) {
                throw new HttpClientException("peer disconnect [errno=").put(nf.errno()).put(']');
            }
        }
        return n;
    }

    private void resetFragmentState() {
        fragmentOpcode = -1;
        fragmentBufPos = 0;
    }

    private void sendCloseFrameEcho(int code) {
        try {
            controlFrameBuffer.reset();
            WebSocketSendBuffer.FrameInfo frame = controlFrameBuffer.writeCloseFrame(code, null);
            doSend(controlFrameBuffer.getBufferPtr() + frame.offset, frame.length, 1000);
            controlFrameBuffer.reset();
        } catch (Exception e) {
            LOG.error("Failed to echo close frame: {}", e.getMessage());
        }
    }

    private void sendPongFrame(long payloadPtr, int payloadLen) {
        try {
            controlFrameBuffer.reset();
            WebSocketSendBuffer.FrameInfo frame = controlFrameBuffer.writePongFrame(payloadPtr, payloadLen);
            doSend(controlFrameBuffer.getBufferPtr() + frame.offset, frame.length, 1000);
            controlFrameBuffer.reset();
        } catch (Exception e) {
            LOG.error("Failed to send pong: {}", e.getMessage());
        }
    }

    private int tryParseFrame(WebSocketFrameHandler handler) {
        if (recvPos <= recvReadPos) {
            return PARSE_NEED_MORE;
        }

        frameParser.reset();
        int consumed = frameParser.parse(recvBufPtr + recvReadPos, recvBufPtr + recvPos);

        if (frameParser.getState() == WebSocketFrameParser.STATE_NEED_MORE ||
                frameParser.getState() == WebSocketFrameParser.STATE_NEED_PAYLOAD) {
            return PARSE_NEED_MORE;
        }

        if (frameParser.getState() == WebSocketFrameParser.STATE_ERROR) {
            int errorCode = frameParser.getErrorCode();
            try {
                sendCloseFrame(errorCode, null, 1000);
            } catch (Exception e) {
                // Best-effort close frame before disconnect
            }
            throw new HttpClientException("WebSocket frame parse error: ")
                    .put(WebSocketCloseCode.describe(errorCode));
        }

        if (frameParser.getState() == WebSocketFrameParser.STATE_COMPLETE) {
            long payloadPtr = recvBufPtr + recvReadPos + frameParser.getHeaderSize();
            long payloadLength = frameParser.getPayloadLength();
            if (payloadLength > Integer.MAX_VALUE) {
                throw new HttpClientException("WebSocket frame payload too large [length=")
                        .put(payloadLength).put(']');
            }
            int payloadLen = (int) payloadLength;

            // Handle frame by opcode
            int opcode = frameParser.getOpcode();
            switch (opcode) {
                case WebSocketOpcode.PING:
                    // Auto-respond with pong
                    sendPongFrame(payloadPtr, payloadLen);
                    if (handler != null) {
                        handler.onPing(payloadPtr, payloadLen);
                    }
                    break;
                case WebSocketOpcode.PONG:
                    if (handler != null) {
                        handler.onPong(payloadPtr, payloadLen);
                    }
                    break;
                case WebSocketOpcode.CLOSE:
                    int closeCode = 0;
                    String reason = null;
                    if (payloadLen >= 2) {
                        closeCode = ((Unsafe.getUnsafe().getByte(payloadPtr) & 0xFF) << 8)
                                | (Unsafe.getUnsafe().getByte(payloadPtr + 1) & 0xFF);
                        if (payloadLen > 2) {
                            byte[] reasonBytes = new byte[payloadLen - 2];
                            for (int i = 0; i < reasonBytes.length; i++) {
                                reasonBytes[i] = Unsafe.getUnsafe().getByte(payloadPtr + 2 + i);
                            }
                            reason = new String(reasonBytes, StandardCharsets.UTF_8);
                        }
                    }
                    // RFC 6455 Section 5.5.1: echo a close frame back before
                    // marking the connection as no longer upgraded
                    sendCloseFrameEcho(closeCode);
                    upgraded = false;
                    if (handler != null) {
                        handler.onClose(closeCode, reason);
                    }
                    break;
                case WebSocketOpcode.BINARY:
                case WebSocketOpcode.TEXT:
                    if (frameParser.isFin()) {
                        if (fragmentOpcode != -1) {
                            throw new HttpClientException("WebSocket protocol error: new data frame during fragmented message");
                        }
                        if (handler != null) {
                            if (opcode == WebSocketOpcode.BINARY) {
                                handler.onBinaryMessage(payloadPtr, payloadLen);
                            } else {
                                handler.onTextMessage(payloadPtr, payloadLen);
                            }
                        }
                    } else {
                        if (fragmentOpcode != -1) {
                            throw new HttpClientException("WebSocket protocol error: new data frame during fragmented message");
                        }
                        fragmentOpcode = opcode;
                        appendToFragmentBuffer(payloadPtr, payloadLen);
                    }
                    break;
                case WebSocketOpcode.CONTINUATION:
                    if (fragmentOpcode == -1) {
                        throw new HttpClientException("WebSocket protocol error: continuation frame without initial fragment");
                    }
                    appendToFragmentBuffer(payloadPtr, payloadLen);
                    if (frameParser.isFin()) {
                        if (handler != null) {
                            if (fragmentOpcode == WebSocketOpcode.BINARY) {
                                handler.onBinaryMessage(fragmentBufPtr, fragmentBufPos);
                            } else {
                                handler.onTextMessage(fragmentBufPtr, fragmentBufPos);
                            }
                        }
                        resetFragmentState();
                    }
                    break;
            }

            // A handler callback above may have close()d this client:
            // CursorWebSocketSendLoop's NACK/close recycle swaps in a new
            // client and synchronously closes this one (swapClient), then
            // control unwinds back here. close() -> disconnect() has already
            // zeroed recvPos/recvReadPos and freed recvBufPtr -- advancing
            // the read position or compacting would corrupt that state
            // (negative recvPos today; a memmove on freed memory if the
            // zeroing ever moved). The frame was fully dispatched, so
            // in-callback close is a supported contract: report success
            // and touch nothing. Same-thread, so the closed read is exact.
            if (closed.get()) {
                return PARSE_OK;
            }

            // Advance read position
            recvReadPos += consumed;

            // Rewind once drained; a partial tail stays put until the next
            // recv compacts it. Compacting here, per frame, memmoved the rest
            // of a burst once per frame: quadratic in the burst.
            if (recvReadPos == recvPos) {
                recvReadPos = 0;
                recvPos = 0;
            }

            return PARSE_OK;
        }

        return PARSE_INCOMPLETE;
    }

    private static String extractSingleHeaderStrict(String response, String headerName, String displayName) {
        int headerLen = headerName.length();
        int responseLen = response.length();
        String found = null;
        int lineStart = response.indexOf("\r\n");
        while (lineStart >= 0 && lineStart + 2 + headerLen <= responseLen) {
            int hStart = lineStart + 2;
            if (response.regionMatches(true, hStart, headerName, 0, headerLen)) {
                int valueStart = hStart + headerLen;
                int lineEnd = response.indexOf('\r', valueStart);
                if (lineEnd < 0) {
                    lineEnd = responseLen;
                }
                if (found != null) {
                    throw new QwpManagedHandshakeRefusedException(
                            101,
                            "invalid_message",
                            displayName,
                            true,
                            "duplicate managed response header: " + displayName
                    );
                }
                found = response.substring(valueStart, lineEnd).trim();
            }
            lineStart = response.indexOf("\r\n", hStart);
        }
        return found;
    }

    private void validateUpgradeResponse(int headerEnd) {
        // Extract response as string for parsing
        byte[] responseBytes = new byte[headerEnd];
        for (int i = 0; i < headerEnd; i++) {
            responseBytes[i] = Unsafe.getUnsafe().getByte(recvBufPtr + i);
        }
        String response = new String(responseBytes, StandardCharsets.US_ASCII);

        if (!response.startsWith("HTTP/1.1 101")) {
            String statusLine = response.split("\r\n")[0];
            upgradeStatusCode = parseStatusCode(statusLine);
            upgradeRejectErrorCode = extractHeaderValues(response, QUESTDB_ERROR_CODE_HEADER_NAME);
            if (upgradeStatusCode == 401) {
                upgradeRejectWwwAuthenticate = extractHeaderValues(response, "WWW-Authenticate:");
            }
            if (upgradeStatusCode == 421) {
                upgradeRejectRole = extractRoleHeader(response);
                upgradeRejectZone = extractZoneHeader(response);
            }
            upgradeRejectReason = extractRejectReason(response, headerEnd);
            if (qwpManagedBinding != null) {
                if (upgradeStatusCode >= 300 && upgradeStatusCode <= 399) {
                    throw new QwpManagedHandshakeRefusedException(
                            upgradeStatusCode,
                            "not_authorized",
                            null,
                            false,
                            "HTTP redirect refused on managed QWP upgrade: " + statusLine
                    );
                }
                if (upgradeStatusCode != 401 && upgradeStatusCode != 403) {
                    boolean retriable = !"unsupported_configuration".equals(upgradeRejectErrorCode)
                            && (upgradeStatusCode == 409
                            || upgradeStatusCode == 421
                            || upgradeStatusCode == 429
                            || upgradeStatusCode >= 500);
                    String errCode = upgradeRejectErrorCode != null ? upgradeRejectErrorCode
                            : (upgradeStatusCode == 409 ? "superseded"
                            : (upgradeStatusCode == 429 ? "capacity_exhausted"
                            : (upgradeStatusCode == 503 ? "authority_unavailable" : "invalid_message")));
                    String msg = "managed QWP upgrade refused: " + statusLine
                            + " [code=" + errCode + ']'
                            + (upgradeRejectReason != null ? " [reason=" + upgradeRejectReason + ']' : "");
                    throw new QwpManagedHandshakeRefusedException(upgradeStatusCode, errCode, null, retriable, msg);
                }
            }
            WebSocketUpgradeException ex = new WebSocketUpgradeException(
                    upgradeStatusCode, upgradeRejectRole, "WebSocket upgrade failed: ");
            ex.put(statusLine);
            if (upgradeRejectReason != null) {
                ex.put(" [reason=").put(upgradeRejectReason).put(']');
            }
            throw ex;
        }

        // Verify Upgrade: websocket (case-insensitive value per RFC 6455 Section 4.1)
        if (excludesHeaderValue(response, "Upgrade:", "websocket", true)) {
            throw new HttpClientException("Missing or invalid Upgrade header in WebSocket response");
        }

        // Verify Connection: Upgrade (case-insensitive value per RFC 6455 Section 4.1)
        if (excludesHeaderValue(response, "Connection:", "Upgrade", true)) {
            throw new HttpClientException("Missing or invalid Connection header in WebSocket response");
        }

        // Verify Sec-WebSocket-Accept (exact value match per RFC 6455 Section 4.1)
        String expectedAccept = computeAcceptKey(handshakeKey);
        if (excludesHeaderValue(response, "Sec-WebSocket-Accept:", expectedAccept, false)) {
            throw new HttpClientException("Invalid Sec-WebSocket-Accept header");
        }

        // Extract X-QWP-Version (optional, defaults to 1 if absent).
        // Reject a server-advertised version outside [1, qwpMaxVersion]: this
        // is per-endpoint, not cluster-wide (a rolling upgrade can leave one
        // node ahead of or behind its peers), so the connect loop classifies
        // it as a transport error and walks to the next host. The typed
        // QwpVersionMismatchException lets the cursor send loop's terminal
        // classifier match by instanceof rather than message sniffing; see
        // failover.md §6.
        serverQwpVersion = extractQwpVersion(response);
        if (serverQwpVersion < 1 || serverQwpVersion > qwpMaxVersion) {
            throw new QwpVersionMismatchException(serverQwpVersion, qwpMaxVersion);
        }

        // Extract X-QWP-Durable-Ack confirmation (optional, absent when the
        // server cannot grant the requested tier set or the client requested
        // none). Only meaningful when qwpDurableAckTiers is not NONE; the
        // sender checks this value to fail at connect rather than silently
        // missing trim signals. The server echoes the granted set verbatim
        // (or the "enabled" token for a legacy "true" request); anything
        // else is a partial or foreign grant and counts as a denial --
        // all-or-nothing, never a silent downgrade.
        serverDurableAckEcho = extractDurableAckEcho(response);
        String expectedDurableAckToken = DurableAckTiers.expectedConfirmToken(qwpDurableAckTiers);
        serverDurableAckEnabled = expectedDurableAckToken != null
                && expectedDurableAckToken.equalsIgnoreCase(serverDurableAckEcho);

        // An absent confirmation means an older server. A present value is a
        // protocol assertion, so a requested handshake must reject anything
        // other than the single defined value instead of treating it as legacy.
        if (isQwpRequestSchema) {
            String schemaValue = extractUniqueHeaderValue(response, QWP_SCHEMA_HEADER_NAME);
            if (schemaValue != null && !schemaValue.equalsIgnoreCase(QWP_SCHEMA_ENABLED_VALUE)) {
                throw new HttpClientException("Invalid X-QWP-Schema header value: ").put(schemaValue);
            }
            isServerQwpSchemaEnabled = schemaValue != null;
        }

        // Extract X-QWP-Max-Batch-Size (optional). Older servers omit it; the
        // sender falls back to its locally configured byte budget in that case.
        serverMaxBatchSize = extractMaxBatchSize(response);

        // Extract X-QWP-Content-Encoding (optional). Surfaces what level the
        // server actually applied -- which may differ from what this client
        // asked for if the server has qwp.egress.compression.force.level set
        // or the server clamped a client request outside the wire range.
        // 0 means "no zstd" (raw transport, or header absent on older
        // servers); non-zero is the applied level.
        serverNegotiatedZstdLevel = extractContentEncodingZstdLevel(response);

        // Seam 2 managed handshake echo verification BEFORE returning from upgrade() (and BEFORE
        // X-QWP-Owned-By verification so a legacy unmanaged server triggers retriable managed
        // downgrade recovery rather than terminal owned_by mismatch) so ZERO application bytes
        // are ever sent on a silent legacy downgrade or endpoint_reuse mismatch.
        if (qwpManagedBinding != null) {
            String echoedFormat = extractSingleHeaderStrict(
                    response, QWP_MANAGED_FORMAT_HEADER_NAME, ManagedBinding.HEADER_FORMAT);
            if (!StrictMc1Json.FORMAT_MC1.equals(echoedFormat)) {
                throw new QwpManagedHandshakeRefusedException(
                        101,
                        "unsupported_format",
                        "format",
                        true,
                        "server 101 response missing or invalid X-QWP-Managed-Format (got '" + echoedFormat + "')"
                );
            }
            String echoedDurable = extractSingleHeaderStrict(
                    response, QWP_DURABLE_ACK_HEADER_NAME, "X-QWP-Durable-Ack");
            if (expectedDurableAckToken == null
                    || echoedDurable == null
                    || !expectedDurableAckToken.equalsIgnoreCase(echoedDurable)) {
                throw new QwpManagedHandshakeRefusedException(
                        101,
                        "unsupported_configuration",
                        "durable_ack",
                        true,
                        "server 101 response did not confirm X-QWP-Durable-Ack (no silent legacy downgrade)"
                );
            }
            serverDurableAckEcho = echoedDurable;
            serverDurableAckEnabled = true;
            String echoedBinding = extractSingleHeaderStrict(
                    response, QWP_MANAGED_BINDING_HEADER_NAME, ManagedBinding.HEADER_BINDING);
            if (echoedBinding == null || echoedBinding.isEmpty()) {
                throw new QwpManagedHandshakeRefusedException(
                        101,
                        "stale_incarnation",
                        "binding",
                        true,
                        "server 101 response missing X-QWP-Managed-Binding echo"
                );
            }
            if (echoedBinding.length() > ManagedBinding.MAX_BINDING_HEADER_BYTES) {
                throw new QwpManagedHandshakeRefusedException(
                        101,
                        "message_too_large",
                        "binding",
                        true,
                        "server 101 echoed X-QWP-Managed-Binding exceeds " + ManagedBinding.MAX_BINDING_HEADER_BYTES + " bytes"
                );
            }
            if (!qwpManagedBinding.base64UrlBinding().equals(echoedBinding)) {
                String mismatchField = null;
                try {
                    ManagedBinding actual = ManagedBinding.parseCanonicalHeader(echoedBinding);
                    mismatchField = qwpManagedBinding.firstMismatchField(actual);
                } catch (ManagedProtocolException ignored) {
                    // malformed echo
                }
                throw new QwpManagedHandshakeRefusedException(
                        101,
                        "stale_incarnation",
                        mismatchField,
                        true,
                        "server 101 echoed X-QWP-Managed-Binding mismatch"
                                + (mismatchField != null ? " [field=" + mismatchField + ']' : "")
                );
            }
        }

        // A server that accepts the owner echoes it in X-QWP-Owned-By; one that
        // refuses it rejects the upgrade instead. No echo means a server that
        // does not know the header and ignored it, so the tables this client
        // auto-creates would not get the owner. The failure fails the initial
        // connect, also when another endpoint of the round answered 421, while a
        // sender that has connected before keeps retrying it, as it retries every
        // upgrade policy failure, and an orphan drainer retries it within its
        // capability-gap settle budget, as it does a missing durable-ack echo. It
        // carries no status, as the server answered 101 and so did not reject the
        // upgrade itself. See QwpOwnedByMismatchException.
        if (qwpOwnedByHeaderValue != null) {
            String echo = extractHeaderValues(response, QWP_OWNED_BY_HEADER_NAME);
            if (!qwpOwnedByHeaderValue.equals(echo)) {
                throw new QwpOwnedByMismatchException(String.valueOf(host), port, qwpOwnedBy, echo);
            }
        }
    }

    protected final void dieIfTrafficClosed() {
        if (isTrafficClosed) {
            throw new HttpClientException("socket traffic closed");
        }
    }

    protected void dieWaiting(int n) {
        if (n == 1) {
            return;
        }
        if (n == 0) {
            throw new HttpClientException("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
        throw new HttpClientException("queue error [errno=").put(nf.errno()).put(']');
    }

    /**
     * Waits for I/O readiness using platform-specific mechanism.
     *
     * @param timeout timeout in milliseconds
     * @param op      I/O operation (READ or WRITE)
     */
    protected abstract void ioWait(int timeout, int op);

    /**
     * Sets up platform-specific I/O wait mechanism after connection.
     */
    protected abstract void setupIoWait();

    /**
     * Blocks until the socket becomes readable, another thread calls
     * {@link #wake()}, or {@code timeoutMillis} elapses ({@code -1} = no
     * timeout). Returns {@code true} unless it timed out; spurious returns are
     * possible and callers re-check their inputs. The doorbell is stateful: a
     * wake that lands before the wait begins ends it at once. Independent of
     * the readiness queue {@link #ioWait} uses, so a pending wake never leaks
     * into a handshake or send wait.
     */
    public boolean awaitReadableOrWake(int timeoutMillis) {
        recvDrained = false;
        if (socket.hasBufferedInput()) {
            // TLS: decrypted or undecrypted input already sits in user space,
            // invisible to poll(2). Report readable without blocking.
            return true;
        }
        int n = Net.awaitReadableOrRing(socket.getFd(), doorbell, timeoutMillis);
        if (n < 0) {
            throw new HttpClientException("internal error: poll failure [errno=").put(nf.errno()).put(']');
        }
        return n > 0;
    }

    /**
     * Wakes a thread blocked in {@link #awaitReadableOrWake}; with nobody
     * waiting the wake is remembered until the next wait. Safe from any thread,
     * including concurrently with {@link #close()}.
     */
    public void wake() {
        synchronized (wakeLock) {
            if (doorbell >= 0) {
                Net.doorbellRing(doorbell);
            }
        }
    }

    private void closeDoorbell() {
        synchronized (wakeLock) {
            if (doorbell >= 0) {
                Net.doorbellClose(doorbell);
                doorbell = -1;
            }
        }
    }
}
