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

package io.questdb.client.test.cutlass.auth;

import io.questdb.client.std.str.StringSink;
import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A minimal HTTP/1.1 server for tests that impersonates an OIDC identity provider (and,
 * when needed, the QuestDB {@code /settings} endpoint). It speaks just enough HTTP to drive
 * {@link io.questdb.client.cutlass.auth.OidcDeviceAuth}: it reads a request, hands the path
 * and body to a {@link Handler}, and writes back a {@code Content-Length}-framed response on
 * a keep-alive connection.
 */
public class MockOidcServer implements Closeable {
    private final Thread acceptThread;
    private final List<Socket> connSockets = Collections.synchronizedList(new ArrayList<>());
    private final List<Thread> connThreads = Collections.synchronizedList(new ArrayList<>());
    private final Handler handler;
    // The FIRST throwable a Handler raised on a daemon connection thread (typically an assertion inside a
    // handler). handleConnection captures it here rather than letting it die on that thread as a mere
    // transport drop the client may swallow; close() resurfaces it on the test thread.
    private final AtomicReference<Throwable> handlerError = new AtomicReference<>();
    private final Object lifecycleLock = new Object();
    private final List<String> requestAuthHeaders = Collections.synchronizedList(new ArrayList<>());
    private final ServerSocket serverSocket;
    private volatile boolean closed;

    public MockOidcServer(Handler handler) throws IOException {
        this.handler = handler;
        this.serverSocket = TestPorts.openEphemeralLoopbackServerSocket();
        this.acceptThread = new Thread(this::acceptLoop, "mock-oidc-accept");
        this.acceptThread.setDaemon(true);
        this.acceptThread.start();
    }

    public static MockResponse chunkedJson(int status, String body) {
        return new MockResponse(status, body, true);
    }

    public static MockResponse dropConnection() {
        // close the connection without responding, so the client sees a transport failure (connection
        // reset / EOF) on this request - used to simulate an unreachable endpoint that is co-located with
        // a working one on the same mock origin
        MockResponse response = new MockResponse(0, "", false);
        response.dropConnection = true;
        return response;
    }

    public static MockResponse json(int status, String body) {
        return new MockResponse(status, body, false);
    }

    public static MockResponse oversizedJson(long bodyBytes) {
        // stream a chunked body larger than the client's response-size cap (MAX_RESPONSE_BODY_BYTES), so the
        // bounded read aborts on the cap instead of letting a hostile or MITM'd server stream an endless body
        // and wedge the thread. The payload is all whitespace, which the JSON lexer skips, so the byte cap is
        // what trips - not a parse error, and not the lexer's per-value length limit
        MockResponse response = new MockResponse(200, "", true);
        response.oversizedBodyBytes = bodyBytes;
        return response;
    }

    public static MockResponse raw(String rawResponse) {
        // write the supplied bytes verbatim as the whole HTTP response, so a test can craft a malformed
        // status line (for example a status code carrying control bytes) that the int-typed status factories
        // cannot express
        MockResponse response = new MockResponse(0, "", false);
        response.rawResponse = rawResponse;
        return response;
    }

    public static MockResponse dribble() {
        return dribble(200);
    }

    /**
     * A dribbled chunked body under an arbitrary status, so a test can drive the response-body read bound
     * on the ERROR path (where the status is the verdict and the body is only detail) as well as on the
     * success path.
     */
    public static MockResponse dribble(int status) {
        MockResponse response = new MockResponse(status, "", true);
        response.dribble = true;
        return response;
    }

    /**
     * Dribbles the response HEAD - the status line and headers - one byte at a time and never terminates it,
     * so the client never reaches a complete header block. The body-dribbling {@link #dribble()} above cannot
     * reach this: a client only starts reading a body once the head has parsed, so the head read is a
     * separate bound with a separate loop ({@code ResponseHeaders.await}, not {@code Response.recv}).
     */
    public static MockResponse dribbleHead() {
        MockResponse response = new MockResponse(200, "", true);
        response.dribbleHead = true;
        return response;
    }

    public static MockResponse stall() {
        MockResponse response = new MockResponse(200, "", true);
        response.stall = true;
        return response;
    }

    @Override
    public void close() throws IOException {
        // tear the server down deterministically so a test's threads are gone before its assertions (and
        // assertMemoryLeak's native-memory check) run, instead of lingering as daemon threads that can
        // perturb a later test: mark closed under lifecycleLock, stop accepting and join acceptThread FIRST
        // so no new sockets or handler threads can be started after shutdown begins, then drop every
        // connection (which unblocks a handler reading a socket), then interrupt all connection threads
        // before joining them (interrupt wakes a stalled handler that is sleeping on the response body)
        synchronized (lifecycleLock) {
            closed = true;
        }
        IOException closeError = null;
        try {
            serverSocket.close();
        } catch (IOException e) {
            closeError = e;
        } finally {
            interruptAndJoin(acceptThread);
            List<Socket> socketsSnapshot;
            synchronized (connSockets) {
                socketsSnapshot = new ArrayList<>(connSockets);
            }
            for (Socket s : socketsSnapshot) {
                try {
                    s.close();
                } catch (IOException ignore) {
                    // already closed
                }
            }
            List<Thread> threadsSnapshot;
            synchronized (connThreads) {
                threadsSnapshot = new ArrayList<>(connThreads);
            }
            for (Thread t : threadsSnapshot) {
                t.interrupt();
            }
            for (Thread t : threadsSnapshot) {
                TestWebSocketServer.joinUninterruptibly(t, 5_000L);
            }
        }
        // Resurface a failure a Handler raised on its daemon connection thread (see handleConnection): it is
        // otherwise visible only as a transport drop the client may swallow, turning a broken assertion into a
        // green test. Teardown ran first, so nothing leaks; rethrow after it so a test whose body otherwise
        // passed still fails with the real cause (and one whose body already failed gets it as a suppressed
        // exception on the primary failure).
        Throwable handlerFailure = handlerError.get();
        if (handlerFailure != null) {
            if (closeError != null) {
                handlerFailure.addSuppressed(closeError);
            }
            if (handlerFailure instanceof Error) {
                throw (Error) handlerFailure;
            }
            if (handlerFailure instanceof RuntimeException) {
                throw (RuntimeException) handlerFailure;
            }
            throw new RuntimeException(handlerFailure);
        }
        if (closeError != null) {
            throw closeError;
        }
    }

    /**
     * How many TCP connections this server has accepted since it started.
     * <p>
     * The discriminator for "did the client drop the connection?", which no other observable exposes: a
     * keep-alive reuse and a reconnect send the same bytes and produce the same request count, and this
     * mock never sends {@code Connection: close}, so the client's own choice is the only thing that moves
     * this number. {@code acceptLoop} records a socket before it starts the thread that answers on it, so
     * a client that has read a response head is guaranteed to see that connection counted here.
     *
     * @return the number of accepted connections
     */
    public int connectionsAccepted() {
        return connSockets.size();
    }

    public InetAddress getBindAddress() {
        return serverSocket.getInetAddress();
    }

    public boolean hasLiveThreads() {
        if (acceptThread.isAlive()) {
            return true;
        }
        synchronized (connThreads) {
            for (Thread t : connThreads) {
                if (t.isAlive()) {
                    return true;
                }
            }
        }
        return false;
    }

    public String httpUrl(String path) {
        return "http://127.0.0.1:" + port() + path;
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public List<String> requestAuthHeaders() {
        return requestAuthHeaders;
    }

    private static void interruptAndJoin(Thread t) {
        t.interrupt();
        TestWebSocketServer.joinUninterruptibly(t, 5_000L);
    }

    private static String readLine(InputStream in) throws IOException {
        StringSink sb = new StringSink();
        boolean any = false;
        int c;
        while ((c = in.read()) != -1) {
            any = true;
            if (c == '\r') {
                continue;
            }
            if (c == '\n') {
                return sb.toString();
            }
            sb.put((char) c);
        }
        return any ? sb.toString() : null;
    }

    private static Request readRequest(InputStream in) throws IOException {
        String requestLine = readLine(in);
        if (requestLine == null || requestLine.isEmpty()) {
            return null;
        }
        String[] parts = requestLine.split(" ");
        String method = parts[0];
        String path = parts.length > 1 ? parts[1] : "";
        int contentLength = 0;
        String authorization = null;
        String line;
        while ((line = readLine(in)) != null && !line.isEmpty()) {
            int idx = line.indexOf(':');
            if (idx > 0) {
                String name = line.substring(0, idx).trim();
                if ("content-length".equalsIgnoreCase(name)) {
                    contentLength = Integer.parseInt(line.substring(idx + 1).trim());
                } else if ("authorization".equalsIgnoreCase(name)) {
                    authorization = line.substring(idx + 1).trim();
                }
            }
        }
        String body = "";
        if (contentLength > 0) {
            byte[] buf = new byte[contentLength];
            int read = 0;
            while (read < contentLength) {
                int n = in.read(buf, read, contentLength - read);
                if (n < 0) {
                    break;
                }
                read += n;
            }
            body = new String(buf, 0, read, StandardCharsets.UTF_8);
        }
        return new Request(method, path, body, authorization);
    }

    private static String reason(int status) {
        switch (status) {
            case 200:
                return "OK";
            case 400:
                return "Bad Request";
            case 401:
                return "Unauthorized";
            case 403:
                return "Forbidden";
            case 404:
                return "Not Found";
            default:
                return "Status";
        }
    }

    private static void writeChunked(OutputStream out, byte[] body) throws IOException {
        // split into small chunks so a multi-KB value spans several, exercising the chunked decoder
        final int chunkSize = 64;
        for (int off = 0; off < body.length; off += chunkSize) {
            int len = Math.min(chunkSize, body.length - off);
            out.write((Integer.toHexString(len) + "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(body, off, len);
            out.write("\r\n".getBytes(StandardCharsets.US_ASCII));
        }
        out.write("0\r\n\r\n".getBytes(StandardCharsets.US_ASCII)); // terminal chunk
    }

    private static void writeOversized(OutputStream out, long bodyBytes) throws IOException {
        // chunked body of the requested size, all whitespace after the opening brace so the JSON lexer keeps
        // consuming (no per-value limit) until the client trips its response-size cap. The client aborts and
        // closes the connection mid-stream once the cap is crossed, so tolerate the write failing under us
        out.write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
        final int chunkLen = 64 * 1024;
        final byte[] chunk = new byte[chunkLen];
        Arrays.fill(chunk, (byte) ' ');
        chunk[0] = '{'; // open an object once; the rest is whitespace, an unterminated body the cap cuts short
        final byte[] crlf = "\r\n".getBytes(StandardCharsets.US_ASCII);
        try {
            long remaining = bodyBytes;
            while (remaining > 0) {
                final int len = (int) Math.min(chunkLen, remaining);
                out.write((Integer.toHexString(len) + "\r\n").getBytes(StandardCharsets.US_ASCII));
                out.write(chunk, 0, len);
                out.write(crlf);
                chunk[0] = ' '; // only the first chunk opens the object; the rest is pure whitespace
                remaining -= len;
            }
            out.write("0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
        } catch (IOException ignore) {
            // expected: the client aborts on its response-size cap mid-stream and closes the connection
        }
    }

    private static void writeResponse(OutputStream out, MockResponse response) throws IOException {
        if (response.rawResponse != null) {
            out.write(response.rawResponse.getBytes(StandardCharsets.US_ASCII));
            out.flush();
            return;
        }
        if (response.oversizedBodyBytes > 0) {
            writeOversized(out, response.oversizedBodyBytes);
            return;
        }
        if (response.stall) {
            // send chunked headers then block without sending the body, so the client must abort on its
            // own configured deadline rather than wedging on the HttpClient default timeout
            out.write("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            try {
                Thread.sleep(30_000);
            } catch (InterruptedException ignore) {
            }
            return;
        }
        if (response.dribbleHead) {
            // Dribble the response HEAD one byte at a time and never terminate it: no blank line ever
            // arrives, so the header parser stays incomplete and ResponseHeaders.await keeps looping. Each
            // read makes progress within its budget, so a client that re-armed a per-read timeout would run
            // for (bytes x timeout) - long enough that the @Test timeout fires instead - while one bounding
            // the WHOLE call aborts on its own deadline. Header bytes only, so nothing here can be mistaken
            // for a body. Stop once the client aborts and closes the socket (the write throws).
            // Well-formed throughout - a status line followed by endlessly repeated padding headers - so the
            // client aborts on its deadline rather than on a parse error, which would prove nothing about
            // the bound. The blank line that would end the head is never sent.
            final StringBuilder head = new StringBuilder("HTTP/1.1 200 OK\r\n");
            for (int i = 0; i < 400; i++) {
                head.append("X-Pad-").append(i).append(": pad\r\n");
            }
            final byte[] headBytes = head.toString().getBytes(StandardCharsets.US_ASCII);
            try {
                for (byte headByte : headBytes) {
                    out.write(headByte);
                    out.flush();
                    Thread.sleep(50);
                }
            } catch (IOException | InterruptedException ignore) {
                // the client aborted on its whole-read deadline and closed the socket
            }
            return;
        }
        if (response.dribble) {
            // send chunked headers, then dribble the chunk-size LINE one hex digit at a time (never the
            // terminating CRLF), so the client's single recv() keeps looping on the incomplete line while
            // wall-clock accumulates. This exercises the WHOLE-read timeout bound, not the per-read one: each
            // recvOrDie makes progress (gets a byte) within its shrinking budget, so a client that only re-armed
            // a per-read timeout would loop forever, while one bounding the whole read aborts on its deadline.
            // A modest digit count keeps the accumulated chunk size within a long. Stop once the client aborts
            // and closes the socket (the write throws). The status is whatever the test asked dribble()
            // for, so the same dribble drives the success path and the error path.
            out.write(("HTTP/1.1 " + response.status + " STATUS\r\nContent-Type: application/json\r\n"
                    + "Transfer-Encoding: chunked\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            try {
                for (int i = 0; i < 100; i++) {
                    // leading-zero hex digits of a never-terminated chunk-size line: the parsed size stays 0
                    // (so nothing overflows) while the line never completes, keeping recv() looping
                    out.write('0');
                    out.flush();
                    Thread.sleep(100);
                }
            } catch (IOException | InterruptedException ignore) {
                // the client aborted on its whole-read deadline and closed the socket
            }
            return;
        }
        byte[] bodyBytes = response.body.getBytes(StandardCharsets.UTF_8);
        StringSink head = new StringSink();
        head.put("HTTP/1.1 ").put(response.status).put(' ').put(reason(response.status)).put("\r\n");
        head.put("Content-Type: application/json\r\n");
        if (response.chunked) {
            head.put("Transfer-Encoding: chunked\r\n");
            head.put("\r\n");
            out.write(head.toString().getBytes(StandardCharsets.US_ASCII));
            writeChunked(out, bodyBytes);
        } else {
            head.put("Content-Length: ").put(bodyBytes.length).put("\r\n");
            head.put("\r\n");
            out.write(head.toString().getBytes(StandardCharsets.US_ASCII));
            out.write(bodyBytes);
        }
        out.flush();
    }

    private void acceptLoop() {
        while (!closed && !serverSocket.isClosed()) {
            try {
                Socket socket = serverSocket.accept();
                Thread connThread = new Thread(() -> handleConnection(socket), "mock-oidc-conn");
                connThread.setDaemon(true);
                boolean started;
                synchronized (lifecycleLock) {
                    started = !closed && !serverSocket.isClosed();
                    if (started) {
                        connSockets.add(socket);
                        connThreads.add(connThread);
                        connThread.start();
                    }
                }
                if (!started) {
                    try {
                        socket.close();
                    } catch (IOException ignore) {
                        // closing post-shutdown accepted socket
                    }
                    return;
                }
            } catch (IOException e) {
                // server socket closed, stop accepting
                return;
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (InputStream in = socket.getInputStream(); OutputStream out = socket.getOutputStream()) {
            Request request;
            while ((request = readRequest(in)) != null) {
                requestAuthHeaders.add(request.authorization);
                MockResponse response;
                try {
                    response = handler.handle(request.method, request.path, request.body);
                } catch (Throwable t) {
                    // The Handler runs on this daemon connection thread, where an uncaught throwable - an
                    // assertion inside a handler, most often - is otherwise swallowed: the client sees only a
                    // transport drop it may tolerate (a silent false pass) or retry into an opaque @Test
                    // timeout. Capture the FIRST such failure so close() can resurface it on the test thread,
                    // then drop the connection exactly as a return would, leaving client-visible behaviour
                    // unchanged.
                    handlerError.compareAndSet(null, t);
                    return;
                }
                if (response.dropConnection) {
                    // returning closes the socket (try-with-resources on its streams), so the client's
                    // in-flight read fails with a transport error
                    return;
                }
                writeResponse(out, response);
            }
        } catch (SocketException e) {
            // client closed the connection, expected
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @FunctionalInterface
    public interface Handler {
        MockResponse handle(String method, String path, String body);
    }

    public static class MockResponse {
        final String body;
        final boolean chunked;
        final int status;
        boolean dribble;
        boolean dribbleHead;
        boolean dropConnection;
        long oversizedBodyBytes;
        String rawResponse;
        boolean stall;

        MockResponse(int status, String body, boolean chunked) {
            this.status = status;
            this.body = body;
            this.chunked = chunked;
        }
    }

    public static class Request {
        final String authorization;
        final String body;
        final String method;
        final String path;

        Request(String method, String path, String body, String authorization) {
            this.method = method;
            this.path = path;
            this.body = body;
            this.authorization = authorization;
        }
    }
}
