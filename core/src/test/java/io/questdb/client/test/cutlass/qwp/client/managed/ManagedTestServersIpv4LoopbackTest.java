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
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.test.cutlass.auth.MockOidcServer;
import io.questdb.client.test.cutlass.qwp.client.TestPorts;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Regression tests for explicit IPv4 loopback ({@code 127.0.0.1}) binding under
 * {@code -Djava.net.preferIPv6Addresses=true} and deterministic shutdown across the managed
 * QWP/C5 test servers and {@link MockOidcServer}.
 */
public class ManagedTestServersIpv4LoopbackTest {

    private static final String AUTH_ID = "00000000-0000-4000-8000-000000000209";
    private static final String DB_ID = "00000000-0000-4000-8000-000000000210";
    private static final String NODE_R1 = "00000000-0000-4000-8000-000000000011";

    @Test(timeout = 30_000)
    public void testManagedServersAndMockOidcBindIpv4LoopbackUnderPreferIpv6Addresses() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            verifyAllServersInCurrentJvm();

            // Also run inside a child JVM with -Djava.net.preferIPv6Addresses=true so this test
            // catches any regression back to InetAddress.getLoopbackAddress() under default mvn test flags.
            Path output = Files.createTempFile("qdb-managed-ipv4-bind-probe", ".log");
            Process process = null;
            try {
                String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
                String classpath = buildChildClasspath();
                ProcessBuilder pb = new ProcessBuilder(
                        java,
                        "-ea",
                        "-Djava.net.preferIPv6Addresses=true",
                        "-cp",
                        classpath,
                        ManagedServersIpv4BindProbe.class.getName()
                );
                pb.redirectErrorStream(true);
                pb.redirectOutput(output.toFile());
                process = pb.start();
                boolean finished = process.waitFor(25, TimeUnit.SECONDS);
                if (!finished) {
                    process.destroyForcibly();
                    process.waitFor(5, TimeUnit.SECONDS);
                    String logs = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
                    Assert.fail("child JVM probe timed out under -Djava.net.preferIPv6Addresses=true:\n" + logs);
                }
                int exitCode = process.exitValue();
                if (exitCode != 0) {
                    String logs = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
                    Assert.fail("child JVM probe failed (exit=" + exitCode + ") under -Djava.net.preferIPv6Addresses=true:\n" + logs);
                }
            } finally {
                if (process != null && process.isAlive()) {
                    process.destroyForcibly();
                }
                Files.deleteIfExists(output);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testManagedServersCloseDeterministicallyWithStalledHandshakeAndInterruptedCaller() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("shutdown-ca");
            CertAndKey leaf = ManagedTestPki.issueLeaf(
                    ca, "srv", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});

            // 1. TestManagedQwpQueryServer: raw TCP client stalls before TLS ClientHello.
            TestManagedQwpQueryServer queryServer = new TestManagedQwpQueryServer(
                    leaf, "cluster-1", NODE_R1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 1L, "t");
            Socket stalledQueryClient = new Socket();
            boolean queryInterrupted;
            boolean queryLiveAfterClose;
            int queryOpenAfterClose;
            try {
                stalledQueryClient.setSoTimeout(5_000);
                stalledQueryClient.connect(new InetSocketAddress(TestPorts.ipv4Loopback(), queryServer.getPort()), 5_000);
                awaitTrue(() -> queryServer.openSocketCount() == 1,
                        "TestManagedQwpQueryServer never accepted stalled handshake socket");

                Thread.currentThread().interrupt();
                try {
                    queryServer.close();
                    queryInterrupted = Thread.currentThread().isInterrupted();
                    queryLiveAfterClose = queryServer.hasLiveThreads();
                    queryOpenAfterClose = queryServer.openSocketCount();
                } finally {
                    Thread.interrupted();
                }
                Assert.assertTrue("TestManagedQwpQueryServer.close() must preserve caller interrupt flag", queryInterrupted);
                Assert.assertFalse("TestManagedQwpQueryServer threads must terminate before close() returns", queryLiveAfterClose);
                Assert.assertEquals("TestManagedQwpQueryServer must close all sockets including mid-handshake sockets",
                        0, queryOpenAfterClose);
                assertPeerClosedPromptly(stalledQueryClient, "TestManagedQwpQueryServer");
            } finally {
                closeQuietly(stalledQueryClient);
                queryServer.close();
            }

            // 2. TestManagedQwpServer: raw TCP client stalls before TLS ClientHello.
            TestManagedQwpServer qwpServer = new TestManagedQwpServer(leaf, "t");
            Socket stalledWriteClient = new Socket();
            boolean writeInterrupted;
            boolean writeLiveAfterClose;
            int writeOpenAfterClose;
            try {
                stalledWriteClient.setSoTimeout(5_000);
                stalledWriteClient.connect(new InetSocketAddress(TestPorts.ipv4Loopback(), qwpServer.getPort()), 5_000);
                awaitTrue(() -> qwpServer.openSocketCount() == 1,
                        "TestManagedQwpServer never accepted stalled handshake socket");

                Thread.currentThread().interrupt();
                try {
                    qwpServer.close();
                    writeInterrupted = Thread.currentThread().isInterrupted();
                    writeLiveAfterClose = qwpServer.hasLiveThreads();
                    writeOpenAfterClose = qwpServer.openSocketCount();
                } finally {
                    Thread.interrupted();
                }
                Assert.assertTrue("TestManagedQwpServer.close() must preserve caller interrupt flag", writeInterrupted);
                Assert.assertFalse("TestManagedQwpServer threads must terminate before close() returns", writeLiveAfterClose);
                Assert.assertEquals("TestManagedQwpServer must close all sockets including mid-handshake sockets",
                        0, writeOpenAfterClose);
                assertPeerClosedPromptly(stalledWriteClient, "TestManagedQwpServer");
            } finally {
                closeQuietly(stalledWriteClient);
                qwpServer.close();
            }
        });
    }

    @Test(timeout = 30_000)
    public void testC5DiscoveryServerClosePreservesInterruptFlag() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-close-ca");
            CertAndKey coord = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coord, null, false, AUTH_ID);
            boolean interrupted;
            try {
                Assert.assertEquals(TestPorts.ipv4Loopback(), c5.getBindAddress());
                Thread.currentThread().interrupt();
                try {
                    c5.close();
                    interrupted = Thread.currentThread().isInterrupted();
                } finally {
                    Thread.interrupted();
                }
                Assert.assertTrue("TestC5DiscoveryServer.close() must preserve caller interrupt flag", interrupted);
            } finally {
                c5.close();
            }
        });
    }

    private static void assertPeerClosedPromptly(Socket client, String label) throws IOException {
        byte[] buf = new byte[256];
        try {
            InputStream in = client.getInputStream();
            while (in.read(buf) >= 0) {
                // Drain any TLS close_notify alert bytes written by SSLSocket.close() until EOF.
            }
        } catch (SocketTimeoutException e) {
            Assert.fail(label + ".close() left mid-handshake socket open (timed out waiting for EOF)");
        } catch (IOException expected) {
            // TCP RST after SSLSocket.close() also confirms the server closed the socket promptly.
        }
    }

    private static void awaitTrue(BooleanSupplier cond, String message) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (!cond.getAsBoolean()) {
            if (System.nanoTime() - deadlineNanos >= 0L) {
                Assert.fail(message);
            }
            Thread.sleep(5L);
        }
    }

    private static String buildChildClasspath() {
        String cp = System.getProperty("java.class.path", "");
        String mp = System.getProperty("jdk.module.path", "");
        if (mp == null || mp.isEmpty()) {
            return cp;
        }
        if (cp == null || cp.isEmpty()) {
            return mp;
        }
        return cp + File.pathSeparator + mp;
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private static SSLContext createClientSslContext(CertAndKey ca) throws Exception {
        KeyStore ts = KeyStore.getInstance("PKCS12");
        ts.load(null, null);
        ts.setCertificateEntry("ca", ca.cert);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(null, tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static String readResponseHead(InputStream in) throws IOException {
        StringBuilder response = new StringBuilder();
        while (response.indexOf("\r\n\r\n") < 0) {
            int b = in.read();
            if (b < 0) {
                Assert.fail("server closed connection before sending response headers: " + response);
            }
            response.append((char) b);
            if (response.length() > 8192) {
                Assert.fail("response headers exceeded 8192 bytes");
            }
        }
        return response.toString();
    }

    private static void verifyAllServersInCurrentJvm() throws Exception {
        InetAddress ipv4 = TestPorts.ipv4Loopback();
        Path tmpDir = Files.createTempDirectory("qdb-managed-ipv4-probe");
        try {
            CertAndKey ca = ManagedTestPki.createCa("probe-ca");
            CertAndKey leaf = ManagedTestPki.issueLeaf(
                    ca, "srv", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(tmpDir, "ca.pem");
            SSLContext clientSsl = createClientSslContext(ca);

            // 1. TestManagedQwpQueryServer: binds 127.0.0.1 and serves TLS /read/v1 over 127.0.0.1.
            try (TestManagedQwpQueryServer queryServer = new TestManagedQwpQueryServer(
                    leaf, "cluster-1", NODE_R1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 7L, "t")) {
                Assert.assertEquals("TestManagedQwpQueryServer must bind 127.0.0.1", ipv4, queryServer.getBindAddress());
                try (SSLSocket sock = (SSLSocket) clientSsl.getSocketFactory().createSocket()) {
                    sock.setEnabledProtocols(new String[]{"TLSv1.3"});
                    sock.setSoTimeout(5_000);
                    sock.connect(new InetSocketAddress(ipv4, queryServer.getPort()), 5_000);
                    sock.startHandshake();
                    OutputStream out = sock.getOutputStream();
                    out.write(("GET /read/v1 HTTP/1.1\r\n"
                            + "Host: 127.0.0.1:" + queryServer.getPort() + "\r\n"
                            + "Upgrade: websocket\r\n"
                            + "Connection: Upgrade\r\n"
                            + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                            + "Sec-WebSocket-Version: 13\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String resp = readResponseHead(sock.getInputStream());
                    Assert.assertTrue("TestManagedQwpQueryServer upgrade over 127.0.0.1 failed: " + resp,
                            resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertEquals(1, queryServer.readHandshakes());
                }
            }

            // 2. TestManagedQwpServer: binds 127.0.0.1 and serves TLS /write/v4 over 127.0.0.1.
            try (TestManagedQwpServer writeServer = new TestManagedQwpServer(leaf, "t")) {
                Assert.assertEquals("TestManagedQwpServer must bind 127.0.0.1", ipv4, writeServer.getBindAddress());
                try (SSLSocket sock = (SSLSocket) clientSsl.getSocketFactory().createSocket()) {
                    sock.setEnabledProtocols(new String[]{"TLSv1.3"});
                    sock.setSoTimeout(5_000);
                    sock.connect(new InetSocketAddress(ipv4, writeServer.getPort()), 5_000);
                    sock.startHandshake();
                    OutputStream out = sock.getOutputStream();
                    out.write(("GET /write/v4 HTTP/1.1\r\n"
                            + "Host: 127.0.0.1:" + writeServer.getPort() + "\r\n"
                            + "Upgrade: websocket\r\n"
                            + "Connection: Upgrade\r\n"
                            + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                            + "Sec-WebSocket-Version: 13\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String resp = readResponseHead(sock.getInputStream());
                    Assert.assertTrue("TestManagedQwpServer upgrade over 127.0.0.1 failed: " + resp,
                            resp.startsWith("HTTP/1.1 101 Switching Protocols\r\n"));
                    Assert.assertEquals(1, writeServer.handshakesAccepted());
                }
            }

            // 3. TestC5DiscoveryServer (open + mTLS): binds 127.0.0.1 and serves lookupFresh over wss://127.0.0.1.
            try (TestC5DiscoveryServer c5Open = new TestC5DiscoveryServer(leaf, null, false, AUTH_ID);
                 TestC5DiscoveryServer c5Mtls = new TestC5DiscoveryServer(leaf, ca, true, AUTH_ID, "client.test")) {
                Assert.assertEquals("TestC5DiscoveryServer (open) must bind 127.0.0.1", ipv4, c5Open.getBindAddress());
                Assert.assertEquals("TestC5DiscoveryServer (mTLS) must bind 127.0.0.1", ipv4, c5Mtls.getBindAddress());

                DiscoveryServer r1 = new DiscoveryServer(
                        NODE_R1, 1L, 1L, DiscoveryServerRole.REPLICA,
                        "wss://127.0.0.1:19443", "localhost", "eu-west-1a", true);
                ManagedCursor cur = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 1L);
                c5Open.setState(cur, DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5Open.getPort() + ";discovery_tls_roots=" + caPath + ";";
                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                    LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertTrue("C5 lookupFresh over 127.0.0.1 must succeed, got " + res, res.isOk());
                    Assert.assertEquals(1, c5Open.lookupCount());
                }
            }

            // 4. MockOidcServer: binds 127.0.0.1 and serves HTTP over 127.0.0.1.
            try (MockOidcServer oidc = new MockOidcServer((method, path, body) -> MockOidcServer.json(200, "{}"))) {
                Assert.assertEquals("MockOidcServer must bind 127.0.0.1", ipv4, oidc.getBindAddress());
                try (Socket sock = new Socket()) {
                    sock.setSoTimeout(5_000);
                    sock.connect(new InetSocketAddress(ipv4, oidc.port()), 5_000);
                    OutputStream out = sock.getOutputStream();
                    out.write(("GET /health HTTP/1.1\r\nHost: 127.0.0.1:" + oidc.port() + "\r\nConnection: close\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    String resp = readResponseHead(sock.getInputStream());
                    Assert.assertTrue("MockOidcServer request over 127.0.0.1 failed: " + resp,
                            resp.startsWith("HTTP/1.1 200 OK\r\n"));
                }
            }

            // 5. TestPorts.ClosedPort: refuses connections on explicit 127.0.0.1.
            try (TestPorts.ClosedPort dead = new TestPorts.ClosedPort();
                 Socket sock = new Socket()) {
                try {
                    sock.connect(new InetSocketAddress(ipv4, dead.port()), 5_000);
                    Assert.fail("ClosedPort must refuse 127.0.0.1:" + dead.port());
                } catch (ConnectException expected) {
                    // expected
                }
            }
        } finally {
            Files.deleteIfExists(tmpDir.resolve("ca.pem"));
            Files.deleteIfExists(tmpDir);
        }
    }

    public static final class ManagedServersIpv4BindProbe {
        public static void main(String[] args) throws Exception {
            verifyAllServersInCurrentJvm();
        }
    }
}
