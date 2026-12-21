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
import io.questdb.client.cutlass.http.HttpHeaderParser;
import io.questdb.client.cutlass.http.HttpKeywords;
import io.questdb.client.cutlass.line.array.ArrayBufferAppender;
import io.questdb.client.network.IOOperation;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.Socket;
import io.questdb.client.network.SocketFactory;
import io.questdb.client.network.TlsSessionInitFailedException;
import io.questdb.client.std.BinarySequence;
import io.questdb.client.std.Chars;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Misc;
import io.questdb.client.std.Mutable;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.ObjectPool;
import io.questdb.client.std.QuietCloseable;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.Vect;
import io.questdb.client.std.str.DirectUtf8String;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.std.str.Utf8Sequence;
import io.questdb.client.std.str.Utf8Sink;
import io.questdb.client.std.str.Utf8StringSink;
import io.questdb.client.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.HttpURLConnection;

import static io.questdb.client.cutlass.http.HttpConstants.HEADER_CONNECTION;
import static io.questdb.client.cutlass.http.HttpConstants.HEADER_CONTENT_LENGTH;
import static io.questdb.client.cutlass.http.HttpConstants.HEADER_TRANSFER_ENCODING;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public abstract class HttpClient implements QuietCloseable {
    private static final String HEADER_CONTENT_LENGTH_PREFIX = "Content-Length: ";
    private static final String HTTP_NOT_MODIFIED = String.valueOf(HttpURLConnection.HTTP_NOT_MODIFIED);
    private static final String HTTP_NO_CONTENT = String.valueOf(HttpURLConnection.HTTP_NO_CONTENT);
    private static final Logger LOG = LoggerFactory.getLogger(HttpClient.class);
    protected final NetworkFacade nf;
    protected final Socket socket;
    private final ObjectPool<DirectUtf8String> csPool = new ObjectPool<>(DirectUtf8String.FACTORY, 64);
    private final int connectTimeout;
    private final int defaultTimeout;
    private final boolean fixBrokenConnection;
    private final int maxBufferSize;
    private final Request request = new Request();
    private final ResponseHeaders responseHeaders;
    private final int responseParserBufSize;
    private long bufLo;
    private int bufferSize;
    private long contentStart = -1;
    private CharSequence host;
    private boolean isConnectionCloseRequired;
    private boolean isResponseComplete = true;
    private int port;
    private long ptr = bufLo;
    private long responseParserBufLo;

    public HttpClient(HttpClientConfiguration configuration, SocketFactory socketFactory) {
        this.nf = configuration.getNetworkFacade();
        this.defaultTimeout = configuration.getTimeout();
        this.connectTimeout = configuration.getConnectTimeout();
        this.bufferSize = configuration.getInitialRequestBufferSize();
        this.maxBufferSize = configuration.getMaximumRequestBufferSize();
        this.responseParserBufSize = configuration.getResponseBufferSize();
        this.fixBrokenConnection = configuration.fixBrokenConnection();
        // Stage every acquisition and roll the lot back on any throw. A constructor that fails partway
        // leaves an object nobody can close: it never reaches the caller, so no finally, no try-with-resources
        // and no close() ever runs on it, and whatever it had already taken is lost for the life of the
        // process. The two mallocs and ResponseHeaders' own buffer are native, so the loss is native memory,
        // and the trigger is the same condition that makes these fail in the first place - memory pressure, or
        // fd exhaustion in the socket factory. Retrying then compounds it. Kqueue already guards its
        // constructor this way; this one did not.
        Socket stagedSocket = null;
        long stagedBufLo = 0;
        long stagedResponseParserBufLo = 0;
        try {
            stagedSocket = socketFactory.newInstance(nf, LOG);
            stagedBufLo = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_DEFAULT);
            stagedResponseParserBufLo = Unsafe.malloc(responseParserBufSize, MemoryTag.NATIVE_DEFAULT);
            this.responseHeaders = new ResponseHeaders(stagedResponseParserBufLo, responseParserBufSize, defaultTimeout, 4096, csPool);
        } catch (Throwable t) {
            if (stagedResponseParserBufLo != 0) {
                Unsafe.free(stagedResponseParserBufLo, responseParserBufSize, MemoryTag.NATIVE_DEFAULT);
            }
            if (stagedBufLo != 0) {
                Unsafe.free(stagedBufLo, bufferSize, MemoryTag.NATIVE_DEFAULT);
            }
            Misc.freeSuppressing(stagedSocket, t);
            throw t;
        }
        this.socket = stagedSocket;
        this.bufLo = stagedBufLo;
        this.responseParserBufLo = stagedResponseParserBufLo;
    }

    @Override
    public void close() {
        disconnect();
        if (bufLo != 0) {
            Unsafe.free(bufLo, bufferSize, MemoryTag.NATIVE_DEFAULT);
            bufLo = 0;
            assert responseParserBufLo != 0;
            Unsafe.free(responseParserBufLo, responseParserBufSize, MemoryTag.NATIVE_DEFAULT);
            responseParserBufLo = 0;
        }
        responseHeaders.free();
    }

    public void disconnect() {
        isConnectionCloseRequired = false;
        isResponseComplete = true;
        Misc.free(socket);
    }

    public Request newRequest(CharSequence host, int port) {
        if (!Chars.equalsIgnoreCaseNc(host, this.host) || port != this.port) {
            // Can't reuse the existing connection, if any.
            disconnect();
        }
        this.host = host;
        this.port = port;
        ptr = bufLo;
        contentStart = -1;
        request.contentLengthHeaderReserved = 0;
        request.state = Request.STATE_REQUEST;
        return request;
    }

    private void checkCapacity(long capacity) {
        long usedBytes = ptr - bufLo;
        final long requiredSize = usedBytes + capacity;
        if (requiredSize > bufferSize) {
            growBuffer(requiredSize);
        }
    }

    private int dieIfNegative(int byteCount) {
        if (byteCount < 0) {
            throw new HttpClientException("peer disconnect [errno=").put(nf.errno()).put(']');
        }
        return byteCount;
    }

    private int dieIfNotPositive(int byteCount) {
        dieIfNegative(byteCount);
        if (byteCount == 0) {
            throw new HttpClientException("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
        return byteCount;
    }

    private void growBuffer(long requiredSize) {
        if (requiredSize > maxBufferSize) {
            throw new HttpClientException("transaction is too large, either flush more frequently or " +
                    "increase buffer size \"max_buf_size\" [maxBufferSize=")
                    .putSize(maxBufferSize)
                    .put(", transactionSize=")
                    .putSize(requiredSize)
                    .put(']');
        }
        long newBufferSize = Math.min(Numbers.ceilPow2((int) requiredSize), maxBufferSize);
        long newBufLo = Unsafe.realloc(bufLo, bufferSize, newBufferSize, MemoryTag.NATIVE_DEFAULT);

        long offset = newBufLo - bufLo;

        ptr += offset;
        bufLo = newBufLo;
        bufferSize = (int) newBufferSize;
        if (contentStart > -1) {
            contentStart += offset;
        }
    }

    private boolean isConnectionReusable(CharSequence host, int port) {
        if (!Chars.equalsIgnoreCaseNc(host, this.host) || port != this.port
                || isConnectionCloseRequired || !isResponseComplete) {
            return false;
        }
        if (!fixBrokenConnection) {
            return true;
        }
        return !socket.isPeerClosed() && !socket.hasBufferedInput() && !socket.wantsTlsWrite();
    }

    private void markResponseComplete(boolean hasTrailingBytes) {
        isResponseComplete = true;
        if (hasTrailingBytes || isConnectionCloseRequired) {
            disconnect();
        }
    }

    private int recvOrDie(long lo, int len, int timeout) {
        long startTimeNanos = System.nanoTime();
        int n = dieIfNegative(socket.recv(lo, len));

        if (n == 0) {
            int waitTimeout = timeout > 0 ? remainingTime(timeout, startTimeNanos) : timeout;
            ioWait(waitTimeout, IOOperation.READ);
            n = dieIfNegative(socket.recv(lo, len));
        }
        return n;
    }

    private int remainingTime(int timeoutMillis, long startTimeNanos) {
        timeoutMillis -= (int) NANOSECONDS.toMillis(System.nanoTime() - startTimeNanos);
        if (timeoutMillis <= 0) {
            throw new HttpClientException("timed out [errno=").put(nf.errno()).put(']').flagAsTimeout();
        }
        return timeoutMillis;
    }

    private int sendOrDie(long lo, int len, int timeoutMillis, long startTimeNanos) {
        int waitTimeout = timeoutMillis > 0 ? remainingTime(timeoutMillis, startTimeNanos) : timeoutMillis;
        ioWait(waitTimeout, IOOperation.WRITE);
        int n = dieIfNotPositive(socket.send(lo, len));
        while (socket.wantsTlsWrite()) {
            waitTimeout = timeoutMillis > 0 ? remainingTime(timeoutMillis, startTimeNanos) : timeoutMillis;
            ioWait(waitTimeout, IOOperation.WRITE);
            dieIfNegative(socket.tlsIO(Socket.WRITE_FLAG));
        }
        return n;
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

    protected abstract void ioWait(int timeout, int op);

    protected abstract void setupIoWait();

    private static class BinarySequenceAdapter implements BinarySequence, Mutable {
        private final Utf8StringSink baseSink = new Utf8StringSink();

        @Override
        public byte byteAt(long index) {
            return baseSink.byteAt((int) index);
        }

        @Override
        public void clear() {
            baseSink.clear();
        }

        @Override
        public long length() {
            return baseSink.size();
        }

        BinarySequenceAdapter colon() {
            baseSink.putAscii(':');
            return this;
        }

        BinarySequenceAdapter put(CharSequence value) {
            baseSink.put(value);
            return this;
        }
    }

    private class ChunkedResponseImpl extends AbstractChunkedResponse {
        public ChunkedResponseImpl(long bufLo, long bufHi, int defaultTimeout) {
            super(bufLo, bufHi, defaultTimeout);
        }

        @Override
        protected void onResponseComplete(boolean hasTrailingBytes) {
            markResponseComplete(hasTrailingBytes);
        }

        @Override
        protected int recvOrDie(long bufLo, long bufHi, int timeout) {
            return HttpClient.this.recvOrDie(bufLo, (int) (bufHi - bufLo), timeout);
        }
    }

    public class Request implements Utf8Sink, ArrayBufferAppender {
        private static final int STATE_CONTENT = 5;
        private static final int STATE_HEADER = 4;
        private static final int STATE_QUERY = 3;
        private static final int STATE_REQUEST = 0;
        private static final int STATE_URL = 1;
        private static final int STATE_URL_DONE = 2;
        private BinarySequenceAdapter binarySequenceAdapter;
        private int contentLengthHeaderReserved = 0;
        private int state;
        private boolean urlEncode = false;

        public Request DELETE() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("DELETE ");
        }

        public Request GET() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("GET ");
        }

        public Request POST() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("POST ");
        }

        public Request PUT() {
            assert state == STATE_REQUEST;
            state = STATE_URL;
            return putAscii("PUT ");
        }

        public Request authBasic(CharSequence username, CharSequence password) {
            beforeHeader();
            putAsciiInternal("Authorization: Basic ");
            if (binarySequenceAdapter == null) {
                binarySequenceAdapter = new BinarySequenceAdapter();
            }
            binarySequenceAdapter.clear();
            binarySequenceAdapter.put(username).colon().put(password);
            Chars.base64Encode(binarySequenceAdapter, (int) binarySequenceAdapter.length(), this);
            eol();
            return this;
        }

        public Request authToken(CharSequence token) {
            beforeHeader();
            putAsciiInternal("Authorization: Bearer ");
            putAsciiInternal(token);
            eol();
            return this;
        }

        public int getContentLength() {
            if (contentStart > -1) {
                return (int) (ptr - contentStart);
            } else {
                return 0;
            }
        }

        /**
         * The address of the request's content section, or {@code 0} when no content section has been
         * started - deliberately NOT the {@code -1} sentinel the field carries in that state.
         * <p>
         * Callers pair this with {@link #getContentLength()}, which already reports 0 for the same state, so
         * handing back {@code -1} here produced a view that is empty by length but whose base address is a
         * non-zero, unusable pointer: a {@code ptr() != 0} test reads as true, and pointer arithmetic on it
         * is nonsense. That state became reachable when withContent() started being deferred - an ILP
         * request with an httpTokenProvider sits at the header stage until the first row stamps the
         * Authorization header - so {@code Sender.bufferView()} returned it between every flush and the next
         * row. {@code trimContentToLen} was guarded against the same sentinel; this accessor was not.
         *
         * @return the content-section address, or 0 when there is no content section
         */
        public long getContentStart() {
            return contentStart < 0 ? 0 : contentStart;
        }

        public long getPtr() {
            return ptr;
        }

        public Request header(CharSequence name, CharSequence value) {
            beforeHeader();
            put(name).putAsciiInternal(": ").put(value);
            return eol();
        }

        @Override
        public Request put(@Nullable Utf8Sequence us) {
            if (us != null) {
                int size = us.size();
                checkCapacity(size);
                Utf8s.strCpy(us, size, ptr);
                ptr += size;
            }
            return this;
        }

        @Override
        public Request put(byte b) {
            checkCapacity(1);
            Unsafe.getUnsafe().putByte(ptr, b);
            ptr++;
            return this;
        }

        @Override
        public Request put(@Nullable CharSequence cs) {
            Utf8Sink.super.put(cs);
            return this;
        }

        @Override
        public Request put(char c) {
            Utf8Sink.super.put(c);
            return this;
        }

        @Override
        public Request putAscii(char c) {
            if (urlEncode) {
                putUrlEncoded(c);
            } else {
                putAsciiInternal(c);
            }
            return this;
        }

        @Override
        public Request putAscii(@Nullable CharSequence cs) {
            Utf8Sink.super.putAscii(cs);
            return this;
        }

        @Override
        public Request putAscii(char @NotNull [] chars, int start, int len) {
            assert !urlEncode;
            if (len > 0) {
                if (start < 0 || start > chars.length - len) {
                    throw new IndexOutOfBoundsException("putAscii(char[]) range out of bounds [start=" + start + ", len=" + len + ", chars.length=" + chars.length + ']');
                }
                checkCapacity(len);
                Utf8s.strCpyAscii(chars, start, len, ptr);
                ptr += len;
            }
            return this;
        }

        @Override
        public void putBlockOfBytes(long from, long len) {
            checkCapacity(len);
            Vect.memcpy(ptr, from, len);
            ptr += len;
        }

        @Override
        public void putByte(byte value) {
            put(value);
        }

        @Override
        public void putDouble(double value) {
            checkCapacity(Double.BYTES);
            Unsafe.getUnsafe().putDouble(ptr, value);
            ptr += Double.BYTES;
        }

        @Override
        public void putInt(int value) {
            checkCapacity(Integer.BYTES);
            Unsafe.getUnsafe().putInt(ptr, value);
            ptr += Integer.BYTES;
        }

        @Override
        public void putLong(long value) {
            checkCapacity(Long.BYTES);
            Unsafe.getUnsafe().putLong(ptr, value);
            ptr += Long.BYTES;
        }

        @Override
        public Request putNonAscii(long lo, long hi) {
            final long size = hi - lo;
            checkCapacity(size);
            Vect.memcpy(ptr, lo, size);
            ptr += size;
            return this;
        }

        public Request putQuoted(@NotNull CharSequence cs) {
            putAsciiInternal('\"').put(cs).putAsciiInternal('\"');
            return this;
        }

        public Request query(CharSequence name, CharSequence value) {
            assert state == STATE_URL_DONE || state == STATE_QUERY;
            if (state == STATE_URL_DONE) {
                putAsciiInternal('?');
            } else {
                putAsciiInternal('&');
            }
            state = STATE_QUERY;
            urlEncode = true;
            try {
                put(name).putAsciiInternal('=').put(value);
            } finally {
                urlEncode = false;
            }
            return this;
        }

        public Request query(CharSequence name, Utf8Sequence value) {
            assert state == STATE_URL_DONE || state == STATE_QUERY;
            if (state == STATE_URL_DONE) {
                putAsciiInternal('?');
            } else {
                putAsciiInternal('&');
            }
            state = STATE_QUERY;
            urlEncode = true;
            try {
                put(name).putAsciiInternal('=').put(value);
            } finally {
                urlEncode = false;
            }
            return this;
        }

        public ResponseHeaders send() {
            return send(defaultTimeout);
        }

        /**
         * Sends the HTTP request to the specified host and port with connection management.
         * <p>
         * This method intelligently manages the underlying socket connection:
         * <ul>
         *   <li>Reuses the existing connection if already connected to the same host:port</li>
         *   <li>Establishes a new connection if not connected or connecting to a different host:port</li>
         *   <li>Automatically reconnects if the existing connection is closed or broken (when configured)</li>
         * </ul>
         * <p>
         * The request must be in a valid state (URL set, optional query parameters, headers, or content added)
         * before calling this method. The HTTP version (1.1) and Host header are automatically appended.
         * <p>
         * Common use cases include:
         * <ul>
         *   <li>Failover scenarios - retry the same request on a different server</li>
         *   <li>Multi-publishing - send the same data to multiple endpoints</li>
         * </ul>
         * Important: If the request buffer already contains an HTTP request header with a host
         * then the host will not change! This means reverse proxies routing requests to different
         * host based on the Host header will not work! Routing on TLS SNI will not be affected.
         *
         * @param host    the hostname or IP address to connect to
         * @param port    the port number to connect on
         * @param timeout the request timeout in milliseconds for socket operations
         * @return the parsed response headers from the server
         * @throws AssertionError if the request is not in a valid state
         */
        public ResponseHeaders send(CharSequence host, int port, int timeout) {
            assert state == STATE_URL_DONE || state == STATE_QUERY || state == STATE_HEADER || state == STATE_CONTENT;
            if (socket == null || socket.isClosed()) {
                connect(host, port);
            } else if (!isConnectionReusable(host, port)) {
                disconnect();
                connect(host, port);
            }

            if (state == STATE_URL_DONE || state == STATE_QUERY) {
                putAsciiInternal(" HTTP/1.1").putEOL();
                putAsciiInternal("Host: ").put(host).putAscii(':').put(port).putEOL();
                state = STATE_HEADER;
            }
            if (contentStart == -1) {
                eol();
            }

            isResponseComplete = false;
            isConnectionCloseRequired = false;
            responseHeaders.clear();
            if (contentStart > -1) {
                assert state == STATE_CONTENT;
                sendHeaderAndContent(timeout);
            } else {
                doSend(bufLo, ptr, timeout, System.nanoTime());
            }
            return responseHeaders;
        }

        public ResponseHeaders send(int timeout) {
            return send(host, port, timeout);
        }

        @Override
        public String toString() {
            StringSink ss = new StringSink();
            DirectUtf8String s = new DirectUtf8String();
            s.of(bufLo, ptr);
            ss.put(s);
            return ss.toString();
        }

        /**
         * Rewinds the write pointer to {@code contentLen} bytes into the content section, discarding
         * whatever was written past it.
         * <p>
         * A request that has not reached {@code withContent()} yet has no content section to rewind, and
         * the sentinel guard below is the only thing standing between that state and a SIGSEGV: without it
         * the pointer becomes {@code -1 + contentLen} and the next write to the buffer takes the process
         * down. That state is ordinary, not exotic - an ILP request with an {@code httpTokenProvider} sits
         * at the header stage between every flush and the next row - and {@code Request} is exported, so an
         * external caller can reach it too. {@code HttpClientRequestTrimTest} pins it.
         *
         * @param contentLen the content length to rewind to
         */
        public void trimContentToLen(int contentLen) {
            if (contentStart < 0) {
                // withContent() has not started a content section yet, so contentStart is the -1 sentinel
                // and contentStart + contentLen would be a negative, invalid write pointer that the next
                // write would segfault on. Nothing has been written into a content section, so there is
                // nothing to trim.
                return;
            }
            ptr = contentStart + contentLen;
        }

        public void truncate() {
            throw new UnsupportedOperationException();
        }

        public Request url(CharSequence url) {
            assert state == STATE_URL;
            state = STATE_URL_DONE;
            return put(url);
        }

        public Request withChunkedContent() {
            beforeHeader();

            header("Transfer-Encoding", "chunked");
            putEOL();

            contentLengthHeaderReserved = 0;
            contentStart = ptr;
            state = STATE_CONTENT;
            return this;
        }

        public Request withContent() {
            beforeHeader();

            putAscii(HEADER_CONTENT_LENGTH_PREFIX);
            contentLengthHeaderReserved = ((int) Math.log10(maxBufferSize) + 2) + 4; // length + 2 x EOL
            checkCapacity(contentLengthHeaderReserved);
            ptr += contentLengthHeaderReserved;
            contentStart = ptr;
            state = STATE_CONTENT;
            return this;
        }

        private void beforeHeader() {
            assert state == STATE_QUERY || state == STATE_URL_DONE || state == STATE_HEADER;
            switch (state) {
                case STATE_QUERY:
                case STATE_URL_DONE:
                    put(" HTTP/1.1").eol();
                    putAscii("Host").putAscii(": ").put(host).put(':').put(port).putEOL();
                    state = STATE_HEADER;
                    break;
                case STATE_HEADER:
                    break;
                default:
                    eol();
                    break;
            }
        }

        private void connect(CharSequence host, int port) {
            int fd = nf.socketTcp(true);
            if (fd < 0) {
                throw new HttpClientException("could not allocate a file descriptor").errno(nf.errno());
            }
            if (nf.setTcpNoDelay(fd, true) < 0) {
                LOG.info("could not turn off Nagle's algorithm [fd={}, errno={}]", fd, nf.errno());
            }
            socket.of(fd);

            nf.configureKeepAlive(fd);
            long addrInfo = nf.getAddrInfo(host, port);
            if (addrInfo == -1) {
                disconnect();
                throw new HttpClientException("could not resolve host ").put("[host=").put(host).put("]");
            }

            final int connectResult = connectTimeout > 0
                    ? nf.connectAddrInfoTimeout(fd, addrInfo, connectTimeout)
                    : nf.connectAddrInfo(fd, addrInfo);
            if (connectResult != 0) {
                int errno = nf.errno();
                nf.freeAddrInfo(addrInfo);
                disconnect();
                if (connectResult == NetworkFacade.CONNECT_TIMEOUT) {
                    throw new HttpClientException("connect timed out ").put("[host=").put(host).put(", port=").put(port).put(", timeout=").put(connectTimeout).put(']').flagAsTimeout();
                }
                throw new HttpClientException("could not connect to host ").put("[host=").put(host).put(", port=").put(port).put(", errno=").put(errno).put(']');
            }
            nf.freeAddrInfo(addrInfo);

            if (nf.configureNonBlocking(fd) < 0) {
                int errno = nf.errno();
                disconnect();
                throw new HttpClientException("could not configure socket to be non-blocking [fd=").put(fd).put(", errno=").put(errno).put(']');
            }

            // Register the fd with the event loop before the TLS handshake so the
            // handshake can park on socket readiness via ioWait() instead of
            // busy-spinning on the non-blocking socket.
            setupIoWait();

            if (socket.supportsTls()) {
                // Bound the TLS handshake by the connect budget (falling back to
                // the request timeout when connect_timeout is unset), so a peer
                // that completes TCP but stalls mid-handshake cannot hang or pin a
                // CPU.
                final long tlsHandshakeStartNanos = System.nanoTime();
                final int tlsHandshakeBudgetMillis = connectTimeout > 0 ? connectTimeout : defaultTimeout;
                try {
                    socket.startTlsSession(host, op -> ioWait(remainingTime(tlsHandshakeBudgetMillis, tlsHandshakeStartNanos), op));
                } catch (TlsSessionInitFailedException e) {
                    int errno = nf.errno();
                    disconnect();
                    throw new HttpClientException("could not start TLS session [fd=").put(fd)
                            .put(", error=").put(e.getFlyweightMessage())
                            .put(", errno=").put(errno)
                            .put(']');
                } catch (Throwable t) {
                    // ioWait() throws a timeout-flagged HttpClientException when the
                    // handshake budget is exhausted; any other error can also surface
                    // mid-handshake. Disconnect so the fd and native buffers do not
                    // leak, then propagate.
                    disconnect();
                    throw t;
                }
            }
            HttpClient.this.host = host;
            HttpClient.this.port = port;
            isConnectionCloseRequired = false;
            isResponseComplete = true;
        }

        private void doSend(long lo, long hi, int timeoutMillis, long startTimeNanos) {
            int len = (int) (hi - lo);
            if (len > 0) {
                long p = lo;
                do {
                    final int sent = sendOrDie(p, len, timeoutMillis, startTimeNanos);
                    if (sent > 0) {
                        p += sent;
                        len -= sent;
                    }
                } while (len > 0);
            }
        }

        private Request eol() {
            putEOL();
            return this;
        }

        private Request putAsciiInternal(char c) {
            Utf8Sink.super.putAscii(c);
            return this;
        }

        private Request putAsciiInternal(@Nullable CharSequence cs) {
            if (cs != null) {
                int l = cs.length();
                for (int i = 0; i < l; i++) {
                    Utf8Sink.super.putAscii(cs.charAt(i));
                }
            }
            return this;
        }

        private void putUrlEncoded(char c) {
            switch (c) {
                case ' ':
                    putAsciiInternal("%20");
                    break;
                case '!':
                    putAsciiInternal("%21");
                    break;
                case '"':
                    putAsciiInternal("%22");
                    break;
                case '#':
                    putAsciiInternal("%23");
                    break;
                case '$':
                    putAsciiInternal("%24");
                    break;
                case '%':
                    putAsciiInternal("%25");
                    break;
                case '&':
                    putAsciiInternal("%26");
                    break;
                case '\'':
                    putAsciiInternal("%27");
                    break;
                case '(':
                    putAsciiInternal("%28");
                    break;
                case ')':
                    putAsciiInternal("%29");
                    break;
                case '*':
                    putAsciiInternal("%2A");
                    break;
                case '+':
                    putAsciiInternal("%2B");
                    break;
                case ',':
                    putAsciiInternal("%2C");
                    break;
                case '-':
                    putAsciiInternal("%2D");
                    break;
                case '.':
                    putAsciiInternal("%2E");
                    break;
                case '/':
                    putAsciiInternal("%2F");
                    break;
                case ':':
                    putAsciiInternal("%3A");
                    break;
                case ';':
                    putAsciiInternal("%3B");
                    break;
                case '<':
                    putAsciiInternal("%3C");
                    break;
                case '=':
                    putAsciiInternal("%3D");
                    break;
                case '>':
                    putAsciiInternal("%3E");
                    break;
                case '?':
                    putAsciiInternal("%3F");
                    break;
                case '@':
                    putAsciiInternal("%40");
                    break;
                case '[':
                    putAsciiInternal("%5B");
                    break;
                case '\\':
                    putAsciiInternal("%5C");
                    break;
                case ']':
                    putAsciiInternal("%5D");
                    break;
                case '^':
                    putAsciiInternal("%5E");
                    break;
                case '_':
                    putAsciiInternal("%5F");
                    break;
                case '`':
                    putAsciiInternal("%60");
                    break;
                case '{':
                    putAsciiInternal("%7B");
                    break;
                case '|':
                    putAsciiInternal("%7C");
                    break;
                case '}':
                    putAsciiInternal("%7D");
                    break;
                case '\n':
                    putAsciiInternal("%0A");
                    break;
                case '\r':
                    putAsciiInternal("%0D");
                    break;
                case '\t':
                    putAsciiInternal("%09");
                    break;
                default:
                    // there are symbols to escape, but those we do not tend to use at all
                    // https://www.w3schools.com/tags/ref_urlencode.ASP
                    putAsciiInternal(c);
                    break;
            }
        }

        private void sendHeaderAndContent(int timeout) {
            final int contentLength = (int) (ptr - contentStart);

            // Add content bytes into the header.
            final long hi = ptr;
            final long headerHi;
            if (contentLengthHeaderReserved > 0) {
                ptr = contentStart - contentLengthHeaderReserved;
                put(contentLength);
                eol();
                eol();
                headerHi = ptr;
                assert headerHi < contentStart;
                ptr = hi;
            } else {
                headerHi = contentStart;
            }

            final long startTimeNanos = System.nanoTime();
            // Send header.
            doSend(bufLo, headerHi, timeout, startTimeNanos);

            // Send content.
            doSend(contentStart, contentStart + Math.min(hi - contentStart, Integer.MAX_VALUE), timeout, startTimeNanos);
        }
    }

    public class ResponseHeaders extends HttpHeaderParser {
        private final ChunkedResponseImpl chunkedResponse;
        private final int defaultTimeout;
        private final ResponseImpl response;
        private Response activeResponse;

        public ResponseHeaders(long respParserBufLo, int respParserBufSize, int defaultTimeout, int headerBufSize, ObjectPool<DirectUtf8String> pool) {
            super(headerBufSize, pool);
            // Release native memory allocated by the superclass if subclass initialization fails.
            try {
                this.defaultTimeout = defaultTimeout;
                this.response = new ResponseImpl(respParserBufLo, respParserBufLo + respParserBufSize, defaultTimeout);
                this.chunkedResponse = new ChunkedResponseImpl(respParserBufLo, respParserBufLo + respParserBufSize, defaultTimeout);
            } catch (Throwable t) {
                super.close(); // gated on headerPtr != 0, so it is safe and idempotent
                throw t;
            }
        }

        public void await() {
            await(defaultTimeout);
        }

        public void await(int timeout) {
            if (!isIncomplete()) {
                activeResponseOrDie();
                return;
            }
            int totalBytesReceived = 0;
            long unprocessedLo = responseParserBufLo;
            // A positive timeout bounds the whole call, not each socket read - the same rule
            // AbstractResponse.recv and AbstractChunkedResponse.recv apply to the BODY, and for the same
            // reason. recvOrDie returns 0 whenever a read produced no application bytes (an incomplete TLS
            // record that decrypts to nothing is the common case, and the IDP endpoints are required to be
            // https), and a 0 leaves totalBytesReceived unmoved, so the loop neither advances the header
            // parser nor fills its buffer: without one shared deadline it re-arms the full timeout forever
            // and never reaches the "header is too large" escape either. That put no bound at all on
            // OidcDeviceAuth's postForm/fetchJson, which read this head from an untrusted identity provider
            // on the getToken() flush path. A non-positive timeout keeps the legacy "no bound" behaviour.
            final boolean bounded = timeout > 0;
            final long startNanos = bounded ? System.nanoTime() : 0L;
            while (isIncomplete()) {
                int callTimeout = timeout;
                if (bounded) {
                    callTimeout = timeout - (int) ((System.nanoTime() - startNanos) / 1_000_000L);
                    if (callTimeout <= 0) {
                        throw new HttpClientException("timed out reading the response head").flagAsTimeout();
                    }
                }
                final int len = recvOrDie(responseParserBufLo + totalBytesReceived, responseParserBufSize - totalBytesReceived, callTimeout);
                if (len > 0) {
                    totalBytesReceived += len;
                    unprocessedLo = parse(unprocessedLo, responseParserBufLo + totalBytesReceived, false, true);
                    if (isIncomplete()) {
                        totalBytesReceived = 0;
                        unprocessedLo = responseParserBufLo;
                    }
                }
            }
            beginResponse(unprocessedLo, responseParserBufLo + totalBytesReceived);
        }

        @Override
        public void clear() {
            super.clear();
            csPool.clear();
            activeResponse = null;
        }

        // Note: we don't free parser memory here.
        // Instead, the client does it when it's closed by calling free() method.
        @Override
        public void close() {
            disconnect();
            clear();
        }

        public Response getResponse() {
            return activeResponseOrDie();
        }

        public boolean isChunked() {
            return activeResponseOrDie() == chunkedResponse;
        }

        private Response activeResponseOrDie() {
            if (activeResponse == null) {
                if (isIncomplete()) {
                    throw new HttpClientException("http response headers not yet received");
                }
                throw new HttpClientException("http response not available");
            }
            return activeResponse;
        }

        private void beginResponse(long lo, long hi) {
            activeResponse = null;
            final Utf8Sequence protocol = getProtocol();
            isConnectionCloseRequired = HttpKeywords.isConnectionClose(getHeader(HEADER_CONNECTION))
                    || !Utf8s.equalsNcAscii("HTTP/1.1", protocol);
            final Utf8Sequence statusCode = getStatusCode();
            if (statusCode != null && (Utf8s.equalsNcAscii(HTTP_NO_CONTENT, statusCode) || Utf8s.equalsNcAscii(HTTP_NOT_MODIFIED, statusCode))) {
                response.begin(lo, hi, 0);
                activeResponse = response;
                return;
            }
            if (HttpKeywords.isChunked(getHeader(HEADER_TRANSFER_ENCODING))) {
                chunkedResponse.begin(lo, hi);
                activeResponse = chunkedResponse;
                return;
            }
            final long contentLength = getContentLength();
            if (getHeader(HEADER_CONTENT_LENGTH) != null) {
                if (contentLength < 0) {
                    throw new HttpClientException("negative Content-Length [contentLength=").put(contentLength).put(']');
                }
                if (contentLength > bufferSize) {
                    throw new HttpClientException("insufficient http client buffer size: " + contentLength);
                }
                response.begin(lo, hi, contentLength);
                activeResponse = response;
                return;
            }
            isConnectionCloseRequired = true;
            response.begin(lo, hi, contentLength);
            activeResponse = response;
        }

        private void free() {
            super.close();
        }
    }

    private class ResponseImpl extends AbstractResponse {
        public ResponseImpl(long bufLo, long bufHi, int defaultTimeout) {
            super(bufLo, bufHi, defaultTimeout);
        }

        @Override
        protected void onResponseComplete(boolean hasTrailingBytes) {
            markResponseComplete(hasTrailingBytes);
        }

        @Override
        protected int recvOrDie(long bufLo, long bufHi, int timeout) {
            return HttpClient.this.recvOrDie(bufLo, (int) (bufHi - bufLo), timeout);
        }
    }
}
