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

package io.questdb.client.test.cutlass.http.client;

import io.questdb.client.ClientTlsConfiguration;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.HttpClientConfiguration;
import io.questdb.client.cutlass.http.HttpException;
import io.questdb.client.cutlass.http.HttpKeywords;
import io.questdb.client.cutlass.http.client.Fragment;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.cutlass.http.client.HttpClientOsx;
import io.questdb.client.cutlass.http.client.Response;
import io.questdb.client.cutlass.http.client.WebSocketClientOsx;
import io.questdb.client.network.IOOperation;
import io.questdb.client.network.JavaTlsClientSocketFactory;
import io.questdb.client.network.KqueueFacade;
import io.questdb.client.network.KqueueFacadeImpl;
import io.questdb.client.network.Net;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.std.Chars;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Os;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.std.str.Utf8String;
import io.questdb.client.test.cutlass.qwp.websocket.TestTls;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Focused regression tests for {@link HttpClient} keep-alive reuse, HTTP framing,
 * TLS stale-connection detection, and platform poller error formatting.
 */
public class HttpClientReconnectTest {

    @Test(timeout = 30_000)
    public void test304NotModifiedAnd204NoContentAreBodylessAndReusable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String[] responses = {
                    "HTTP/1.1 204 No Content\r\n\r\n",
                    "HTTP/1.1 304 Not Modified\r\nContent-Length: 100\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
            };
            final AtomicInteger accepted = new AtomicInteger();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = startSequentialResponseServer(server, "http-bodyless-reuse-server", responses, accepted, serverError);

                try (HttpClient client = HttpClientFactory.newPlainTextInstance(DefaultHttpClientConfiguration.INSTANCE)) {
                    HttpClient.ResponseHeaders h1 = client.newRequest("127.0.0.1", port).GET().url("/204").send(5_000);
                    h1.await(5_000);
                    Assert.assertNull(h1.getResponse().recv(5_000));

                    HttpClient.ResponseHeaders h2 = client.newRequest("127.0.0.1", port).GET().url("/304").send(5_000);
                    h2.await(5_000);
                    Assert.assertNull(h2.getResponse().recv(5_000));

                    HttpClient.ResponseHeaders h3 = client.newRequest("127.0.0.1", port).GET().url("/200").send(5_000);
                    h3.await(5_000);
                    Assert.assertEquals("ok", drainBody(h3.getResponse(), 5_000));
                } finally {
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("server failed", serverError.get());
                }
                Assert.assertEquals("all 3 requests should reuse 1 TCP connection", 1, accepted.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testCaseInsensitiveHostReusesConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger accepted = new AtomicInteger();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                String[] responses = {
                        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
                        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
                };
                Thread t = startSequentialResponseServer(server, "http-case-host-server", responses, accepted, serverError);

                try (HttpClient client = HttpClientFactory.newPlainTextInstance(DefaultHttpClientConfiguration.INSTANCE)) {
                    HttpClient.ResponseHeaders h1 = client.newRequest("LOCALHOST", port).GET().url("/1").send(5_000);
                    h1.await(5_000);
                    Assert.assertEquals("ok", drainBody(h1.getResponse(), 5_000));

                    HttpClient.ResponseHeaders h2 = client.newRequest("localhost", port).GET().url("/2").send(5_000);
                    h2.await(5_000);
                    Assert.assertEquals("ok", drainBody(h2.getResponse(), 5_000));
                } finally {
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("server failed", serverError.get());
                }
                Assert.assertEquals("case-insensitive host must reuse connection", 1, accepted.get());
            }
        });
    }

    @Test
    public void testCharsEqualsIgnoreCaseNcAndHttpKeywordsIsConnectionClose() {
        Assert.assertTrue(Chars.equalsIgnoreCaseNc("localhost", "LOCALHOST"));
        Assert.assertTrue(Chars.equalsIgnoreCaseNc(new StringBuilder("Example.COM"), "example.com"));
        Assert.assertFalse(Chars.equalsIgnoreCaseNc("localhost", null));
        Assert.assertFalse(Chars.equalsIgnoreCaseNc("localhost", "localhos"));

        Assert.assertTrue(HttpKeywords.isConnectionClose(new Utf8String("close")));
        Assert.assertTrue(HttpKeywords.isConnectionClose(new Utf8String("CLOSE")));
        Assert.assertTrue(HttpKeywords.isConnectionClose(new Utf8String("keep-alive, close")));
        Assert.assertTrue(HttpKeywords.isConnectionClose(new Utf8String("close, upgrade")));
        Assert.assertTrue(HttpKeywords.isConnectionClose(new Utf8String(" \tClose\t ")));

        Assert.assertFalse(HttpKeywords.isConnectionClose(null));
        Assert.assertFalse(HttpKeywords.isConnectionClose(new Utf8String("")));
        Assert.assertFalse(HttpKeywords.isConnectionClose(new Utf8String("keep-alive")));
        Assert.assertFalse(HttpKeywords.isConnectionClose(new Utf8String("close-now")));
        Assert.assertFalse(HttpKeywords.isConnectionClose(new Utf8String("myclose")));
    }

    @Test(timeout = 30_000)
    public void testConnectionCloseHttp10AndIncompleteResponseForceNewConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok",
                    "ok",
                    true
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nConnection: keep-alive, CLOSE\r\nContent-Length: 2\r\n\r\nok",
                    "ok",
                    true
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok",
                    "ok",
                    true
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
                    "",
                    false
            );
            // Undrained body must never reuse the socket for the next request.
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
                    "",
                    false
            );
            // Trailing bytes after Content-Length, chunked terminal, and 204 must clamp & disconnect.
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokEXTRA",
                    "ok",
                    true
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\nEXTRA",
                    "ok",
                    true
            );
            assertResponseForcesNewConnection(
                    "HTTP/1.1 204 No Content\r\n\r\nEXTRA",
                    "",
                    false
            );
        });
    }

    @Test
    public void testKqueueRegisterErrorIncludesErrno() throws Exception {
        Assume.assumeTrue("kqueue is only available on macOS/FreeBSD", Os.type == Os.DARWIN || Os.type == Os.FREEBSD);
        TestUtils.assertMemoryLeak(() -> {
            final NetworkFacade fakeNf = new NetworkFacadeImpl() {
                @Override
                public int errno() {
                    return 22;
                }
            };
            final KqueueFacade failingKqueue = new KqueueFacade() {
                @Override
                public NetworkFacade getNetworkFacade() {
                    return fakeNf;
                }

                @Override
                public int kevent(int kq, long changeList, int nChanges, long eventList, int nEvents, int timeout) {
                    return -1;
                }

                @Override
                public int kqueue() {
                    return KqueueFacadeImpl.INSTANCE.kqueue();
                }
            };
            final HttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public KqueueFacade getKQueueFacade() {
                    return failingKqueue;
                }

                @Override
                public NetworkFacade getNetworkFacade() {
                    return fakeNf;
                }
            };

            class TestHttpClientOsx extends HttpClientOsx {
                TestHttpClientOsx() {
                    super(cfg, PlainSocketFactory.INSTANCE);
                }

                @Override
                public void ioWait(int timeout, int op) {
                    super.ioWait(timeout, op);
                }
            }
            class TestWebSocketClientOsx extends WebSocketClientOsx {
                TestWebSocketClientOsx() {
                    super(cfg, PlainSocketFactory.INSTANCE);
                }

                @Override
                public void ioWait(int timeout, int op) {
                    super.ioWait(timeout, op);
                }
            }

            try (TestHttpClientOsx httpOsx = new TestHttpClientOsx()) {
                try {
                    httpOsx.ioWait(100, IOOperation.READ);
                    Assert.fail("expected HttpClientException");
                } catch (HttpClientException expected) {
                    TestUtils.assertContains(expected.getMessage(), "errno=22]");
                }
            }

            try (TestWebSocketClientOsx wsOsx = new TestWebSocketClientOsx()) {
                try {
                    wsOsx.ioWait(100, IOOperation.WRITE);
                    Assert.fail("expected HttpClientException");
                } catch (HttpClientException expected) {
                    TestUtils.assertContains(expected.getMessage(), "errno=22]");
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testNegativeContentLengthIsRejectedAndForcesNewConnection() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicInteger accepted = new AtomicInteger();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try {
                        try (Socket conn1 = server.accept()) {
                            accepted.incrementAndGet();
                            readHttpHeaders(conn1.getInputStream());
                            conn1.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: -5\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                            conn1.getOutputStream().flush();
                        }
                        try (Socket conn2 = server.accept()) {
                            accepted.incrementAndGet();
                            readHttpHeaders(conn2.getInputStream());
                            conn2.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".getBytes(StandardCharsets.US_ASCII));
                            conn2.getOutputStream().flush();
                        }
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "http-neg-cl-server");
                t.setDaemon(true);
                t.start();

                try (HttpClient client = HttpClientFactory.newPlainTextInstance(DefaultHttpClientConfiguration.INSTANCE)) {
                    HttpClient.ResponseHeaders h1 = client.newRequest("127.0.0.1", port).GET().url("/bad").send(5_000);
                    try {
                        h1.await(5_000);
                        Assert.fail("expected negative Content-Length rejection");
                    } catch (HttpException expected) {
                        TestUtils.assertContains(expected.getMessage(), "negative Content-Length");
                    }
                    try {
                        h1.getResponse();
                        Assert.fail("getResponse must fail after response header error");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "http response not available");
                    }

                    // Next request without manual disconnect() must still open a fresh connection.
                    HttpClient.ResponseHeaders h2 = client.newRequest("127.0.0.1", port).GET().url("/good").send(5_000);
                    h2.await(5_000);
                    Assert.assertEquals("ok", drainBody(h2.getResponse(), 5_000));
                } finally {
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("server failed", serverError.get());
                }
                Assert.assertEquals(2, accepted.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testTlsPeerCloseNotifyWithoutTcpFinReconnects() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final AtomicInteger accepted = new AtomicInteger();
            final CountDownLatch response1Consumed = new CountDownLatch(1);
            final CountDownLatch closeNotifyFlushed = new CountDownLatch(1);
            final AtomicInteger alertLen = new AtomicInteger();
            final CountDownLatch testDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try {
                        // Connection 1: answer 1 request, wait until client consumes it, then send
                        // TLS close_notify WITHOUT TCP FIN so idle isPeerClosed() probing is exercised.
                        final Socket conn1 = server.accept();
                        try {
                            accepted.incrementAndGet();
                            SSLEngine e1 = serverSsl.createSSLEngine();
                            e1.setUseClientMode(false);
                            ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                            ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                            ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                            TestTls.runServerHandshake(e1, conn1.getInputStream(), conn1.getOutputStream(), netIn, appIn, netOut);
                            readTlsHttpRequest(e1, conn1.getInputStream(), netIn, appIn);
                            byte[] rsp1 = TestTls.wrapToBytes(e1, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\none".getBytes(StandardCharsets.US_ASCII), netOut);
                            conn1.getOutputStream().write(rsp1);
                            conn1.getOutputStream().flush();

                            Assert.assertTrue(response1Consumed.await(10, TimeUnit.SECONDS));

                            // Send close_notify but leave conn1 open so no TCP FIN is sent.
                            byte[] alert = TestTls.wrapCloseNotify(e1, netOut);
                            alertLen.set(alert.length);
                            conn1.getOutputStream().write(alert);
                            conn1.getOutputStream().flush();
                            closeNotifyFlushed.countDown();

                            try (Socket conn2 = server.accept()) {
                                accepted.incrementAndGet();
                                SSLEngine e2 = serverSsl.createSSLEngine();
                                e2.setUseClientMode(false);
                                ByteBuffer netIn2 = ByteBuffer.allocate(32 * 1024);
                                ByteBuffer appIn2 = ByteBuffer.allocate(32 * 1024);
                                ByteBuffer netOut2 = ByteBuffer.allocate(64 * 1024);
                                TestTls.runServerHandshake(e2, conn2.getInputStream(), conn2.getOutputStream(), netIn2, appIn2, netOut2);
                                readTlsHttpRequest(e2, conn2.getInputStream(), netIn2, appIn2);
                                byte[] rsp2 = TestTls.wrapToBytes(e2, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\ntwo".getBytes(StandardCharsets.US_ASCII), netOut2);
                                conn2.getOutputStream().write(rsp2);
                                conn2.getOutputStream().flush();
                                testDone.await(10, TimeUnit.SECONDS);
                            }
                        } finally {
                            conn1.close();
                        }
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "tls-close-notify-reconnect-server");
                t.setDaemon(true);
                t.start();

                final AtomicReference<io.questdb.client.network.Socket> clientSocket = new AtomicReference<>();
                try (HttpClient client = HttpClientFactory.newInstance(
                        DefaultHttpClientConfiguration.INSTANCE,
                        (nf, log) -> {
                            io.questdb.client.network.Socket s = JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(nf, log);
                            clientSocket.set(s);
                            return s;
                        }
                )) {
                    HttpClient.ResponseHeaders h1 = client.newRequest("127.0.0.1", port).GET().url("/1").send(5_000);
                    h1.await(5_000);
                    Assert.assertEquals("one", drainBody(h1.getResponse(), 5_000));
                    response1Consumed.countDown();

                    Assert.assertTrue(closeNotifyFlushed.await(10, TimeUnit.SECONDS));
                    awaitClientReadableBytes(clientSocket.get(), alertLen.get());

                    HttpClient.ResponseHeaders h2 = client.newRequest("127.0.0.1", port).GET().url("/2").send(5_000);
                    h2.await(5_000);
                    Assert.assertEquals("two", drainBody(h2.getResponse(), 5_000));
                } finally {
                    response1Consumed.countDown();
                    testDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("TLS reconnect server failed", serverError.get());
                }
                Assert.assertEquals("close_notify without TCP FIN must trigger reconnect", 2, accepted.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testTlsChunkedResponseSecondRecvAfterCloseDoesNotCrash() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertTlsChunkedSecondRecvReturnsNullAndReconnects(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n"
            );
            assertTlsChunkedSecondRecvReturnsNullAndReconnects(
                    "HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n"
            );
            assertTlsChunkedSecondRecvReturnsNullAndReconnects(
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\nEXTRA"
            );
        });
    }

    @Test(timeout = 30_000)
    public void testTlsRecvAfterExplicitDisconnectThrowsHttpClientException() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final CountDownLatch testDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = TestTls.serverSocketFactory().createServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (Socket conn = server.accept()) {
                        readHttpHeaders(conn.getInputStream());
                        conn.getOutputStream().write(
                                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhe".getBytes(StandardCharsets.US_ASCII)
                        );
                        conn.getOutputStream().flush();
                        testDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "tls-disconnect-mid-response-server");
                t.setDaemon(true);
                t.start();

                try (HttpClient client = HttpClientFactory.newTlsInstance(
                        DefaultHttpClientConfiguration.INSTANCE,
                        ClientTlsConfiguration.INSECURE_NO_VALIDATION
                )) {
                    HttpClient.ResponseHeaders h = client.newRequest("127.0.0.1", port).GET().url("/partial").send(5_000);
                    h.await(5_000);
                    Response rsp = h.getResponse();
                    Assert.assertNotNull(rsp.recv(5_000));

                    client.disconnect();
                    try {
                        rsp.recv(5_000);
                        Assert.fail("expected HttpClientException on closed TLS socket");
                    } catch (HttpClientException expected) {
                        TestUtils.assertContains(expected.getMessage(), "peer disconnect");
                    }
                } finally {
                    testDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("TLS server failed", serverError.get());
                }
            }
        });
    }

    private static void assertTlsChunkedSecondRecvReturnsNullAndReconnects(String firstResponse) throws Exception {
        final AtomicInteger accepted = new AtomicInteger();
        final CountDownLatch testDone = new CountDownLatch(1);
        final AtomicReference<Throwable> serverError = new AtomicReference<>();

        try (ServerSocket server = TestTls.serverSocketFactory().createServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = server.getLocalPort();
            Thread t = new Thread(() -> {
                try {
                    // Keep conn1 open so only the client's disconnect closes the TLS socket.
                    try (Socket conn1 = server.accept()) {
                        accepted.incrementAndGet();
                        readHttpHeaders(conn1.getInputStream());
                        conn1.getOutputStream().write(firstResponse.getBytes(StandardCharsets.US_ASCII));
                        conn1.getOutputStream().flush();

                        try (Socket conn2 = server.accept()) {
                            accepted.incrementAndGet();
                            readHttpHeaders(conn2.getInputStream());
                            conn2.getOutputStream().write(
                                    "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecond".getBytes(StandardCharsets.US_ASCII)
                            );
                            conn2.getOutputStream().flush();
                            testDone.await(10, TimeUnit.SECONDS);
                        }
                    }
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                }
            }, "tls-chunked-second-recv-server");
            t.setDaemon(true);
            t.start();

            try (HttpClient client = HttpClientFactory.newTlsInstance(
                    DefaultHttpClientConfiguration.INSTANCE,
                    ClientTlsConfiguration.INSECURE_NO_VALIDATION
            )) {
                HttpClient.ResponseHeaders h1 = client.newRequest("127.0.0.1", port).GET().url("/1").send(5_000);
                h1.await(5_000);
                Response rsp = h1.getResponse();
                Assert.assertEquals("ok", drainBody(rsp, 5_000));
                Assert.assertNull(rsp.recv(5_000));
                Assert.assertNull(rsp.recv());

                HttpClient.ResponseHeaders h2 = client.newRequest("127.0.0.1", port).GET().url("/2").send(5_000);
                h2.await(5_000);
                Assert.assertEquals("second", drainBody(h2.getResponse(), 5_000));
            } finally {
                testDone.countDown();
                server.close();
                t.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("TLS server failed for response: " + firstResponse, serverError.get());
            }
            Assert.assertEquals("expected fresh connection for: " + firstResponse, 2, accepted.get());
        }
    }

    private static void assertResponseForcesNewConnection(
            String firstResponse,
            String expectedFirstBody,
            boolean drainFirstBody
    ) throws Exception {
        final AtomicInteger accepted = new AtomicInteger();
        final AtomicReference<Throwable> serverError = new AtomicReference<>();
        final CountDownLatch testDone = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = server.getLocalPort();
            Thread t = new Thread(() -> {
                try {
                    // Keep conn1 open so only the client's own disconnect decision can cause conn2.
                    try (Socket conn1 = server.accept()) {
                        accepted.incrementAndGet();
                        readHttpHeaders(conn1.getInputStream());
                        conn1.getOutputStream().write(firstResponse.getBytes(StandardCharsets.US_ASCII));
                        conn1.getOutputStream().flush();

                        try (Socket conn2 = server.accept()) {
                            accepted.incrementAndGet();
                            readHttpHeaders(conn2.getInputStream());
                            conn2.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecond".getBytes(StandardCharsets.US_ASCII));
                            conn2.getOutputStream().flush();
                            testDone.await(10, TimeUnit.SECONDS);
                        }
                    }
                } catch (Throwable th) {
                    serverError.compareAndSet(null, th);
                }
            }, "http-force-new-conn-server");
            t.setDaemon(true);
            t.start();

            try (HttpClient client = HttpClientFactory.newPlainTextInstance(DefaultHttpClientConfiguration.INSTANCE)) {
                HttpClient.ResponseHeaders h1 = client.newRequest("127.0.0.1", port).GET().url("/1").send(5_000);
                h1.await(5_000);
                if (drainFirstBody) {
                    Assert.assertEquals(expectedFirstBody, drainBody(h1.getResponse(), 5_000));
                }

                HttpClient.ResponseHeaders h2 = client.newRequest("127.0.0.1", port).GET().url("/2").send(5_000);
                h2.await(5_000);
                Assert.assertEquals("second", drainBody(h2.getResponse(), 5_000));
            } finally {
                testDone.countDown();
                server.close();
                t.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("server failed for response: " + firstResponse, serverError.get());
            }
            Assert.assertEquals("expected fresh connection for: " + firstResponse, 2, accepted.get());
        }
    }

    private static void awaitClientReadableBytes(io.questdb.client.network.Socket clientSocket, int minBytes) {
        int fd = clientSocket.getFd();
        long buf = Unsafe.malloc(minBytes, MemoryTag.NATIVE_DEFAULT);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (Net.peek(fd, buf, minBytes) < minBytes) {
                if (System.nanoTime() > deadline) {
                    Assert.fail("timed out waiting for " + minBytes + " close_notify bytes on client socket");
                }
                Os.sleep(2);
            }
        } finally {
            Unsafe.free(buf, minBytes, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static String drainBody(Response response, int timeoutMillis) {
        StringSink sink = new StringSink();
        Fragment fragment;
        while ((fragment = response.recv(timeoutMillis)) != null) {
            for (long p = fragment.lo(); p < fragment.hi(); p++) {
                sink.put((char) Unsafe.getUnsafe().getByte(p));
            }
        }
        return sink.toString();
    }

    private static Thread startSequentialResponseServer(
            ServerSocket server,
            String threadName,
            String[] responses,
            AtomicInteger accepted,
            AtomicReference<Throwable> serverError
    ) {
        Thread t = new Thread(() -> {
            int nextResponse = 0;
            try {
                server.setSoTimeout(5_000);
                while (nextResponse < responses.length) {
                    try (Socket conn = server.accept()) {
                        accepted.incrementAndGet();
                        InputStream in = conn.getInputStream();
                        OutputStream out = conn.getOutputStream();
                        while (nextResponse < responses.length && tryReadHttpHeaders(in)) {
                            out.write(responses[nextResponse++].getBytes(StandardCharsets.US_ASCII));
                            out.flush();
                        }
                    }
                }
            } catch (Throwable th) {
                if (!server.isClosed()) {
                    serverError.compareAndSet(null, th);
                }
            }
        }, threadName);
        t.setDaemon(true);
        t.start();
        return t;
    }

    private static void readHttpHeaders(InputStream in) throws IOException {
        if (!tryReadHttpHeaders(in)) {
            throw new IOException("EOF reading HTTP request headers");
        }
    }

    private static boolean tryReadHttpHeaders(InputStream in) throws IOException {
        int matched = 0;
        boolean sawByte = false;
        while (matched < 4) {
            int b = in.read();
            if (b < 0) {
                if (!sawByte) {
                    return false;
                }
                throw new IOException("EOF reading HTTP request headers");
            }
            sawByte = true;
            if ((matched == 0 || matched == 2) && b == '\r') {
                matched++;
            } else if ((matched == 1 || matched == 3) && b == '\n') {
                matched++;
            } else {
                matched = b == '\r' ? 1 : 0;
            }
        }
        return true;
    }

    private static void readTlsHttpRequest(
            SSLEngine engine,
            InputStream in,
            ByteBuffer netIn,
            ByteBuffer appIn
    ) throws IOException {
        StringBuilder sb = new StringBuilder();
        byte[] tmp = new byte[4096];
        while (sb.indexOf("\r\n\r\n") < 0) {
            appIn.clear();
            SSLEngineResult res = engine.unwrap(netIn, appIn);
            appIn.flip();
            while (appIn.hasRemaining()) {
                sb.append((char) appIn.get());
            }
            if (res.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                netIn.compact();
                int n = in.read(tmp, 0, Math.min(tmp.length, netIn.remaining()));
                if (n < 0) {
                    throw new IOException("EOF reading TLS HTTP request");
                }
                netIn.put(tmp, 0, n);
                netIn.flip();
            }
        }
    }
}
