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

import io.questdb.client.ConnectionHealth;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.cutlass.http.client.WebSocketUpgradeException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpConnectionHealthTracker;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorWatchStateMachine;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.tools.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Real mutual-TLS RFC 6455 WebSocket integration tests for {@link CoordinatorDiscoveryClient}
 * speaking the normative {@code mc/1} {@code WSS /v1/discovery} protocol.
 */
public class CoordinatorDiscoveryClientMtlsTest {

    private static final String AUTHORITY_ID = "01960000-0000-7000-8000-000000000001";
    private static final String DATABASE_ID = "01960000-0000-7000-8000-000000000002";
    private static final String GRANT_OP_ID = "op-grant-1";
    private static final String INTENT_DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String INTENT_OP_ID = "op-intent-1";
    private static final String NODE_A = "01960000-0000-7000-8000-00000000000a";
    private static final String NODE_B = "01960000-0000-7000-8000-00000000000b";
    private static final char[] PASS = "changeit".toCharArray();
    private static final ManagedScope SCOPE = new ManagedScope(AUTHORITY_ID, "prod", "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private static SSLContext clientMtlsContext;
    private static SSLContext clientNoKeyContext;
    private static File pkiDir;
    private static SSLContext serverMtlsContext;
    private static SSLContext untrustedServerContext;

    @BeforeClass
    public static void generateEphemeralMtlsPki() throws Exception {
        pkiDir = Files.createTempDirectory("qwp-coord-mtls-pki-").toFile();
        String keytool = locateKeytool();

        File caJks = new File(pkiDir, "ca.p12");
        File caCer = new File(pkiDir, "ca.cer");
        File srvJks = new File(pkiDir, "server.p12");
        File srvCsr = new File(pkiDir, "server.csr");
        File srvCer = new File(pkiDir, "server.cer");
        File cliJks = new File(pkiDir, "client.p12");
        File cliCsr = new File(pkiDir, "client.csr");
        File cliCer = new File(pkiDir, "client.cer");
        File trustJks = new File(pkiDir, "trust.p12");
        File rogueJks = new File(pkiDir, "rogue.p12");

        // 1. Root CA
        runKeytool(keytool, "-genkeypair", "-alias", "ca", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=QdbTestCA", "-ext", "bc:c=ca:true", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", caJks.getAbsolutePath(),
                "-storepass", "changeit", "-keypass", "changeit");
        runKeytool(keytool, "-exportcert", "-alias", "ca", "-rfc",
                "-keystore", caJks.getAbsolutePath(), "-storetype", "PKCS12",
                "-storepass", "changeit", "-file", caCer.getAbsolutePath());

        // 2. Shared truststore with CA
        runKeytool(keytool, "-importcert", "-noprompt", "-alias", "ca",
                "-file", caCer.getAbsolutePath(),
                "-keystore", trustJks.getAbsolutePath(), "-storetype", "PKCS12",
                "-storepass", "changeit");

        // 3. Server cert signed by CA with DNS, wildcard, IPv4, IPv6 loopback & full-hex IPv6 SANs
        runKeytool(keytool, "-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=coord-1.internal", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", srvJks.getAbsolutePath(),
                "-storepass", "changeit", "-keypass", "changeit");
        runKeytool(keytool, "-certreq", "-alias", "server",
                "-keystore", srvJks.getAbsolutePath(), "-storetype", "PKCS12",
                "-storepass", "changeit", "-file", srvCsr.getAbsolutePath());
        runKeytool(keytool, "-gencert", "-alias", "ca", "-rfc", "-validity", "2",
                "-keystore", caJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit",
                "-infile", srvCsr.getAbsolutePath(), "-outfile", srvCer.getAbsolutePath(),
                "-ext", "SAN=dns:localhost,dns:coord-1.internal,dns:*.good.internal,dns:*.com,ip:127.0.0.1,ip:::1,ip:2001:db8:abcd::ef01",
                "-ext", "eku=serverAuth");
        runKeytool(keytool, "-importcert", "-noprompt", "-alias", "ca",
                "-file", caCer.getAbsolutePath(),
                "-keystore", srvJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit");
        runKeytool(keytool, "-importcert", "-noprompt", "-alias", "server",
                "-file", srvCer.getAbsolutePath(),
                "-keystore", srvJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit");

        // 4. Client mTLS cert signed by CA
        runKeytool(keytool, "-genkeypair", "-alias", "client", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=client-ingest-1", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", cliJks.getAbsolutePath(),
                "-storepass", "changeit", "-keypass", "changeit");
        runKeytool(keytool, "-certreq", "-alias", "client",
                "-keystore", cliJks.getAbsolutePath(), "-storetype", "PKCS12",
                "-storepass", "changeit", "-file", cliCsr.getAbsolutePath());
        runKeytool(keytool, "-gencert", "-alias", "ca", "-rfc", "-validity", "2",
                "-keystore", caJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit",
                "-infile", cliCsr.getAbsolutePath(), "-outfile", cliCer.getAbsolutePath(),
                "-ext", "eku=clientAuth");
        runKeytool(keytool, "-importcert", "-noprompt", "-alias", "ca",
                "-file", caCer.getAbsolutePath(),
                "-keystore", cliJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit");
        runKeytool(keytool, "-importcert", "-noprompt", "-alias", "client",
                "-file", cliCer.getAbsolutePath(),
                "-keystore", cliJks.getAbsolutePath(), "-storetype", "PKCS12", "-storepass", "changeit");

        // 5. Untrusted self-signed server cert
        runKeytool(keytool, "-genkeypair", "-alias", "rogue", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=coord-1.internal", "-validity", "2",
                "-ext", "SAN=dns:localhost,dns:coord-1.internal,ip:127.0.0.1",
                "-storetype", "PKCS12", "-keystore", rogueJks.getAbsolutePath(),
                "-storepass", "changeit", "-keypass", "changeit");

        serverMtlsContext = buildSslContext(srvJks, trustJks);
        clientMtlsContext = buildSslContext(cliJks, trustJks);
        clientNoKeyContext = buildSslContext(null, trustJks);
        untrustedServerContext = buildSslContext(rogueJks, trustJks);
    }

    @AfterClass
    public static void cleanupPki() {
        if (pkiDir != null) {
            File[] files = pkiDir.listFiles();
            if (files != null) {
                for (int i = 0; i < files.length; i++) {
                    files[i].delete();
                }
            }
            pkiDir.delete();
        }
    }

    @Test
    public void testClientCloseAbortsActiveWatchAndInFlightLookupPromptly() throws Exception {
        final CountDownLatch watchAccepted = new CountDownLatch(1);
        final CountDownLatch lookupAccepted = new CountDownLatch(1);
        final CountDownLatch releaseServers = new CountDownLatch(1);

        try (final ServerSocket silentWatch = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
             final ServerSocket silentLookup = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            Thread watchAcceptor = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = silentWatch.accept()) {
                        watchAccepted.countDown();
                        releaseServers.await(10, TimeUnit.SECONDS);
                    } catch (Exception ignored) {
                    }
                }
            }, "silent-watch-close-test");
            Thread lookupAcceptor = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = silentLookup.accept()) {
                        lookupAccepted.countDown();
                        releaseServers.await(10, TimeUnit.SECONDS);
                    } catch (Exception ignored) {
                    }
                }
            }, "silent-lookup-close-test");
            watchAcceptor.setDaemon(true);
            lookupAcceptor.setDaemon(true);
            watchAcceptor.start();
            lookupAcceptor.start();

            try {
                // 1. CoordinatorDiscoveryClient.close() aborts active watch in-flight TLS handshake promptly.
                CoordinatorDiscoveryClient client1 = new CoordinatorDiscoveryClient(
                        singleEndpointConfig(silentWatch.getLocalPort(), "coord-1.internal", 5_000L)
                );
                client1.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                Assert.assertTrue(watchAccepted.await(5, TimeUnit.SECONDS));
                long t0 = System.nanoTime();
                client1.close();
                long closeWatchMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                Assert.assertTrue("client.close() must abort active watch promptly (< 1000 ms), took " + closeWatchMs + " ms",
                        closeWatchMs < 1_000L);

                // 2. CoordinatorDiscoveryClient.close() aborts an in-flight lookupFresh() promptly.
                final CoordinatorDiscoveryClient client2 = new CoordinatorDiscoveryClient(
                        singleEndpointConfig(silentLookup.getLocalPort(), "coord-1.internal", 5_000L)
                );
                ExecutorService exec = Executors.newSingleThreadExecutor();
                try {
                    Future<ManagedDiscoveryClient.LookupResult> fut = exec.submit(new Callable<ManagedDiscoveryClient.LookupResult>() {
                        @Override
                        public ManagedDiscoveryClient.LookupResult call() {
                            return client2.lookupFresh(10_000L);
                        }
                    });
                    Assert.assertTrue(lookupAccepted.await(5, TimeUnit.SECONDS));
                    long t1 = System.nanoTime();
                    client2.close();
                    ManagedDiscoveryClient.LookupResult res = fut.get(3, TimeUnit.SECONDS);
                    long abortLookupMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t1);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
                    Assert.assertEquals("client_closed", res.reason());
                    Assert.assertTrue("client.close() must abort in-flight lookupFresh promptly (< 1000 ms), took " + abortLookupMs + " ms",
                            abortLookupMs < 1_000L);
                } finally {
                    exec.shutdownNow();
                }
            } finally {
                releaseServers.countDown();
                watchAcceptor.join(2_000L);
                lookupAcceptor.join(2_000L);
            }
        }
    }

    @Test
    public void testConcurrentLookupFreshAndWatchReaders() throws Exception {
        final AtomicReference<ManagedBinding> currentBinding = new AtomicReference<ManagedBinding>(bindingFor(NODE_A, 1L, 1L, 9001));
        final AtomicReference<ManagedCursor> currentCursor = new AtomicReference<ManagedCursor>(cursor(1L, 10L));
        final List<WatchClientConn> watchConns = new CopyOnWriteArrayList<WatchClientConn>();

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String text = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(text.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                @SuppressWarnings("unchecked")
                Map<String, Object> payload = (Map<String, Object>) req.get("payload");
                if (payload.containsKey("resume_after")) {
                    ManagedCursor snapCursor = currentCursor.get();
                    ManagedBinding snapBinding = currentBinding.get();
                    WatchClientConn wc = new WatchClientConn(session);
                    watchConns.add(wc);
                    session.sendText(snapshotFrameJson(reqId, snapCursor, activeProjectionMap(snapBinding)));
                    wc.awaitClose();
                } else {
                    session.sendText(lookupReplyJson(reqId, "active", currentCursor.get(), currentBinding.get(), "active"));
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = singleEndpointConfig(server.port(), "coord-1.internal", 5_000L);
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                final CountDownLatch watch1SawB = new CountDownLatch(1);
                final CountDownLatch watch2SawB = new CountDownLatch(1);
                final CountDownLatch bothAttached = new CountDownLatch(2);

                ManagedDiscoveryClient.WatchHandle w1 = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        bothAttached.countDown();
                        if (projection.kind() == ManagedDiscoveryClient.WatchProjection.Kind.ACTIVE
                                && NODE_B.equals(projection.binding().grant().owner().nodeId())) {
                            watch1SawB.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                ManagedDiscoveryClient.WatchHandle w2 = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        bothAttached.countDown();
                        if (projection.kind() == ManagedDiscoveryClient.WatchProjection.Kind.ACTIVE
                                && NODE_B.equals(projection.binding().grant().owner().nodeId())) {
                            watch2SawB.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });

                try {
                    Assert.assertTrue("both watch streams should attach", bothAttached.await(5, TimeUnit.SECONDS));

                    ExecutorService pool = Executors.newFixedThreadPool(4);
                    try {
                        List<Future<Integer>> futures = new ArrayList<Future<Integer>>();
                        for (int t = 0; t < 4; t++) {
                            futures.add(pool.submit(new Callable<Integer>() {
                                @Override
                                public Integer call() {
                                    int ok = 0;
                                    for (int i = 0; i < 6; i++) {
                                        ManagedDiscoveryClient.LookupResult r = client.lookupFresh(5_000L);
                                        if (r.outcome() == ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE) {
                                            ok++;
                                        }
                                    }
                                    return Integer.valueOf(ok);
                                }
                            }));
                        }

                        // Rotate active primary A -> B mid-flight and push event to watches
                        ManagedCursor prev = currentCursor.get();
                        ManagedBinding nextB = bindingFor(NODE_B, 2L, 2L, 9002);
                        ManagedCursor nextC = cursor(1L, 11L);
                        currentBinding.set(nextB);
                        currentCursor.set(nextC);
                        String eventJson = eventFrameJson("stream-1", prev, nextC, activeProjectionMap(nextB));
                        for (int i = 0; i < watchConns.size(); i++) {
                            watchConns.get(i).sendQuietly(eventJson);
                        }

                        for (int i = 0; i < futures.size(); i++) {
                            Assert.assertEquals(Integer.valueOf(6), futures.get(i).get(10, TimeUnit.SECONDS));
                        }
                        Assert.assertTrue("watch 1 should receive B", watch1SawB.await(5, TimeUnit.SECONDS));
                        Assert.assertTrue("watch 2 should receive B", watch2SawB.await(5, TimeUnit.SECONDS));
                        ManagedDiscoveryClient.LookupResult latest = client.lookupFresh(5_000L);
                        Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, latest.outcome());
                        Assert.assertEquals(NODE_B, latest.binding().grant().owner().nodeId());
                    } finally {
                        pool.shutdownNow();
                    }
                } finally {
                    w1.close();
                    w2.close();
                    for (int i = 0; i < watchConns.size(); i++) {
                        watchConns.get(i).release();
                    }
                }
            }
        }
    }

    @Test
    public void testIpv6SanVerificationMatchesCompressedExpandedAndBracketedLiterals() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        CoordinatorDiscoveryConfig.CoordinatorEndpoint ipv6Endpoint =
                CoordinatorDiscoveryConfig.CoordinatorEndpoint.parse("wss://[::1]:9443/v1/discovery", null);
        Assert.assertEquals("::1", ipv6Endpoint.host());
        Assert.assertEquals("[::1]:9443", ipv6Endpoint.hostHeader());
        Assert.assertEquals("::1", ipv6Endpoint.expectedTlsSan());

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "active", cursor(1L, 7L), bindingA, "active"));
            }
        })) {
            // Matching IPv4, IPv6 loopback, non-loopback hex IPv6, and valid multi-label wildcard SANs.
            String[] matchingSans = new String[]{
                    "127.0.0.1",
                    "[::1]",
                    "::1",
                    "0:0:0:0:0:0:0:1",
                    "0000:0000:0000:0000:0000:0000:0000:0001",
                    "[2001:db8:abcd::ef01]",
                    "2001:0DB8:ABCD:0000:0000:0000:0000:EF01",
                    "node1.good.internal"
            };
            for (int i = 0; i < matchingSans.length; i++) {
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        singleEndpointConfig(server.port(), matchingSans[i], 5_000L)
                )) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertEquals("SAN " + matchingSans[i] + " must match server cert",
                            ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, res.outcome());
                    Assert.assertEquals(bindingA, res.binding());
                }
            }

            // Mismatched IPv4, mismatched IPv6, malformed IPv6, and single-label TLD wildcard (*.com) must be rejected.
            String[] rejectedSans = new String[]{
                    "127.0.0.2",
                    "[::2]",
                    "[2001:db8:abce::ef01]",
                    "[2001::db8::1]",
                    "evil.com"
            };
            for (int i = 0; i < rejectedSans.length; i++) {
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        singleEndpointConfig(server.port(), rejectedSans[i], 5_000L)
                )) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(3_000L);
                    Assert.assertEquals("SAN " + rejectedSans[i] + " must be rejected",
                            ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
                }
            }
        }
    }

    @Test
    public void testLookupFreshActiveAndNoActiveOverRealMtls() throws Exception {
        final AtomicReference<String> capturedClientDn = new AtomicReference<String>();
        final AtomicReference<String> capturedAuthorityHdr = new AtomicReference<String>();
        final AtomicReference<String> capturedIdentityHdr = new AtomicReference<String>();
        final AtomicBoolean serveActive = new AtomicBoolean(true);
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                capturedClientDn.set(session.peerClientDn);
                capturedAuthorityHdr.set(session.headers.get("x-questdb-authority"));
                capturedIdentityHdr.set(session.headers.get("x-questdb-identity"));
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                if (serveActive.get()) {
                    session.sendText(lookupReplyJson(reqId, "active", cursor(1L, 5L), bindingA, "active"));
                } else {
                    session.sendText(lookupReplyJson(reqId, "no_active", cursor(1L, 6L), null, "failover_in_progress"));
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = singleEndpointConfig(server.port(), "coord-1.internal", 5_000L);
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.LookupResult first = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, first.outcome());
                Assert.assertEquals(bindingA, first.binding());
                Assert.assertEquals(cursor(1L, 5L), first.cursor());
                Assert.assertNotNull("mTLS client certificate must have been presented", capturedClientDn.get());
                Assert.assertTrue(capturedClientDn.get().contains("CN=client-ingest-1"));
                Assert.assertEquals(AUTHORITY_ID, capturedAuthorityHdr.get());
                Assert.assertEquals("ingest-client-1", capturedIdentityHdr.get());

                // Switch to no_active -> fresh lookup MUST observe no_active (no cached fallback).
                serveActive.set(false);
                ManagedDiscoveryClient.LookupResult second = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.NO_ACTIVE, second.outcome());
                Assert.assertNull(second.binding());
                Assert.assertEquals("failover_in_progress", second.reason());
                Assert.assertEquals(cursor(1L, 6L), second.cursor());
            }
        }
    }

    @Test
    public void testLookupFreshFailsOverPast429EndpointAndAbortsByThread() throws Exception {
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 3L, 9555);
        // 1. HTTP 429 on coordinator 0 must fail over to healthy coordinator 1 instead of returning REFUSED.
        try (MockDiscoveryServer throttled = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                String resp = "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        };
             MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                 @Override
                 public void handle(ServerSession session) throws IOException {
                     String reqText = session.readClientTextFrame();
                     Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                     String reqId = (String) req.get("request_id");
                     session.sendText(lookupReplyJson(reqId, "active", cursor(2L, 21L), bindingB, "active"));
                 }
             })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                    .expectedDatabaseId(DATABASE_ID)
                    .addEndpoint("wss://127.0.0.1:" + throttled.port() + "/v1/discovery", "coord-1.internal")
                    .addEndpoint("wss://127.0.0.1:" + healthy.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("ingest-client-1")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertEquals("429 on coordinator 0 must fail over to healthy coordinator 1",
                        ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, res.outcome());
                Assert.assertEquals(bindingB, res.binding());
            }
        }

        // 2. WebSocket WireErrorReply transient codes ("capacity_exhausted", "rate_limited", "authority_unavailable")
        //    must fail over to healthy peer; non-transient WireErrorReply ("not_authorized") returns REFUSED immediately.
        String[] transientWireCodes = new String[]{"capacity_exhausted", "rate_limited", "authority_unavailable"};
        for (int i = 0; i < transientWireCodes.length; i++) {
            final String code = transientWireCodes[i];
            try (MockDiscoveryServer failing = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                @Override
                public void handle(ServerSession session) throws IOException {
                    String reqText = session.readClientTextFrame();
                    Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                    String reqId = (String) req.get("request_id");
                    session.sendText(wireErrorReplyJson(reqId, code));
                }
            });
                 MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                     @Override
                     public void handle(ServerSession session) throws IOException {
                         String reqText = session.readClientTextFrame();
                         Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                         String reqId = (String) req.get("request_id");
                         session.sendText(lookupReplyJson(reqId, "active", cursor(2L, 22L), bindingB, "active"));
                     }
                 })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                        .expectedDatabaseId(DATABASE_ID)
                        .addEndpoint("wss://127.0.0.1:" + failing.port() + "/v1/discovery", "coord-1.internal")
                        .addEndpoint("wss://127.0.0.1:" + healthy.port() + "/v1/discovery", "coord-1.internal")
                        .clientIdentity("ingest-client-1")
                        .staleThresholdMillis(5_000L)
                        .maxHttpHeaderBytes(16_384)
                        .maxFrameBytes(65_536)
                        .build();
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertEquals("WireErrorReply " + code + " must fail over to healthy peer",
                            ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, res.outcome());
                    Assert.assertEquals(bindingB, res.binding());
                }
            }
        }
        try (MockDiscoveryServer refusing = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(wireErrorReplyJson(reqId, "not_authorized"));
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(refusing.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res.outcome());
                Assert.assertEquals("not_authorized", res.errorCode());
            }
        }

        // 3. abortInFlightLookup(thread) aborts a lookup genuinely blocked in uninterruptible
        //    SSLSocket.startHandshake() (10s SO_TIMEOUT, where interrupt alone cannot unblock)
        //    with reason="request_cancelled" without closing the shared client (follow-up lookup succeeds).
        final CountDownLatch accepted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean stallFirst = new AtomicBoolean(true);
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "active", cursor(2L, 23L), bindingB, "active"));
            }
        }) {
            @Override
            protected void beforeHandshake(SSLSocket sock) {
                if (stallFirst.compareAndSet(true, false)) {
                    // Stall BEFORE TLS handshake starts so client's SSLSocket.startHandshake() blocks
                    // on the full 10s SO_TIMEOUT (uninterruptible by Thread.interrupt() alone).
                    accepted.countDown();
                    try {
                        release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                }
            }
        }) {
            try (final CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L)
            )) {
                final AtomicReference<Thread> lookupThreadRef = new AtomicReference<Thread>();
                final AtomicReference<ManagedDiscoveryClient.LookupResult> resultRef =
                        new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                final CountDownLatch done = new CountDownLatch(1);
                Thread lookupThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        lookupThreadRef.set(Thread.currentThread());
                        resultRef.set(client.lookupFresh(10_000L));
                        done.countDown();
                    }
                }, "in-flight-lookup-worker");
                lookupThread.setDaemon(true);
                lookupThread.start();
                try {
                    Assert.assertTrue(accepted.await(5, TimeUnit.SECONDS));
                    long t0 = System.nanoTime();
                    lookupThread.interrupt();
                    client.abortInFlightLookup(lookupThreadRef.get());
                    Assert.assertTrue("abortInFlightLookup must unblock uninterruptible TLS handshake promptly",
                            done.await(2, TimeUnit.SECONDS));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    Assert.assertTrue("abort took " + elapsedMs + " ms", elapsedMs < 1_000L);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, resultRef.get().outcome());
                    Assert.assertEquals("request_cancelled", resultRef.get().reason());

                    // Shared client must remain usable after single-thread abort.
                    ManagedDiscoveryClient.LookupResult followUp = client.lookupFresh(5_000L);
                    Assert.assertEquals("shared client must serve follow-up lookup after abortInFlightLookup",
                            ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, followUp.outcome());
                    Assert.assertEquals(bindingB, followUp.binding());
                } finally {
                    release.countDown();
                    lookupThread.join(2_000L);
                }
            }
        }

        // 4. Interrupting a thread blocked in readHttpHeaderBytes (WITHOUT calling abortInFlightLookup)
        //    must still unwind within the 250 ms interrupt slice and return reason="request_cancelled".
        final CountDownLatch hdrAccepted = new CountDownLatch(1);
        final CountDownLatch hdrRelease = new CountDownLatch(1);
        try (MockDiscoveryServer slowHdr = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) {
                hdrAccepted.countDown();
                try {
                    hdrRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }
        }) {
            try (final CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(slowHdr.port(), "coord-1.internal", 5_000L)
            )) {
                final AtomicReference<ManagedDiscoveryClient.LookupResult> resultRef =
                        new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                final CountDownLatch done = new CountDownLatch(1);
                Thread lookupThread = new Thread(new Runnable() {
                    @Override
                    public void run() {
                        resultRef.set(client.lookupFresh(10_000L));
                        done.countDown();
                    }
                }, "header-slice-interrupt-worker");
                lookupThread.setDaemon(true);
                lookupThread.start();
                try {
                    Assert.assertTrue(hdrAccepted.await(5, TimeUnit.SECONDS));
                    long t0 = System.nanoTime();
                    lookupThread.interrupt();
                    Assert.assertTrue("250ms readHttpHeaderBytes slice must observe interrupt promptly", done.await(2, TimeUnit.SECONDS));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    Assert.assertTrue("header interrupt slice took " + elapsedMs + " ms", elapsedMs < 1_500L);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, resultRef.get().outcome());
                    Assert.assertEquals("request_cancelled", resultRef.get().reason());
                } finally {
                    hdrRelease.countDown();
                    lookupThread.join(2_000L);
                }
            }
        }
    }

    @Test
    public void testLookupFreshMultiEndpointFailover() throws Exception {
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 3L, 9555);
        int deadPort;
        try (ServerSocket tmp = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            deadPort = tmp.getLocalPort();
        }
        try (MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "active", cursor(2L, 20L), bindingB, "active"));
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                    .expectedDatabaseId(DATABASE_ID)
                    .addEndpoint("wss://127.0.0.1:" + deadPort + "/v1/discovery", "coord-1.internal")
                    .addEndpoint("wss://127.0.0.1:" + healthy.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("ingest-client-1")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.LookupResult result = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, result.outcome());
                Assert.assertEquals(bindingB, result.binding());
            }
        }
    }

    @Test
    public void testLookupFreshQuorumUnavailableNeverFallsBackToCache() throws Exception {
        final AtomicBoolean quorumUp = new AtomicBoolean(true);
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                if (quorumUp.get()) {
                    session.sendText(lookupReplyJson(reqId, "active", cursor(1L, 1L), bindingA, "active"));
                } else {
                    session.sendText(lookupReplyJson(reqId, "unavailable", null, null, "authority_unavailable"));
                }
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.ACTIVE, client.lookupFresh(5_000L).outcome());

                quorumUp.set(false);
                ManagedDiscoveryClient.LookupResult unavailable = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, unavailable.outcome());
                Assert.assertNull(unavailable.binding());
                Assert.assertNull(unavailable.cursor());
                Assert.assertEquals("authority_unavailable", unavailable.reason());
            }
        }
    }

    @Test
    public void testLookupFreshRefusedOn401And403AndHttp302Redirect() throws Exception {
        assertUpgradeStatusOutcome(400, "invalid_message", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "invalid_message");
        assertUpgradeStatusOutcome(401, "unauthenticated", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "unauthenticated");
        assertUpgradeStatusOutcome(403, "not_authorized", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "not_authorized");
        assertUpgradeStatusOutcome(409, "authority_mismatch", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "authority_mismatch");
        assertUpgradeStatusOutcome(422, "invalid_message", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "invalid_message");
        assertUpgradeStatusOutcome(302, null, ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "not_authorized");
        // HTTP 429 and 503 are transient and MUST remain UNAVAILABLE (never terminal REFUSED / orphan quarantine).
        assertUpgradeStatusOutcome(429, null, ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, "capacity_exhausted");
        assertUpgradeStatusOutcome(429, "capacity_exhausted", ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, "capacity_exhausted");
        assertUpgradeStatusOutcome(503, "authority_unavailable", ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, "authority_unavailable");

        // HTTP 409 carrying a peer's DIFFERENT X-QuestDB-Authority header must still return REFUSED (not UNAVAILABLE).
        try (MockDiscoveryServer wrongAuth409 = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                String body = wireErrorReplyJson(null, "authority_mismatch");
                String resp = "HTTP/1.1 409 Conflict\r\n"
                        + "X-QuestDB-Authority: 01960000-0000-7000-8000-ffffffffffff\r\n"
                        + "Content-Length: " + body.length() + "\r\n\r\n"
                        + body;
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(wrongAuth409.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertEquals("409 with different X-QuestDB-Authority must still return REFUSED",
                        ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res.outcome());
                Assert.assertEquals("authority_mismatch", res.errorCode());
            }
        }

        // DiscoveryLookupReply outcome="refused" must preserve "authority_mismatch", "invalid_message", and "unauthenticated".
        String[] preservedRefusalReasons = new String[]{"authority_mismatch", "invalid_message", "unauthenticated"};
        for (int i = 0; i < preservedRefusalReasons.length; i++) {
            final String reason = preservedRefusalReasons[i];
            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                @Override
                public void handle(ServerSession session) throws IOException {
                    String reqText = session.readClientTextFrame();
                    Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                    String reqId = (String) req.get("request_id");
                    session.sendText(lookupReplyJson(reqId, "refused", null, null, reason));
                }
            })) {
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res.outcome());
                    Assert.assertEquals("refusal reason " + reason + " must map verbatim", reason, res.errorCode());
                }
            }
        }
    }

    @Test
    public void testLookupFreshRespectsCallerInterruptWithoutDialing() throws Exception {
        final AtomicInteger dialCount = new AtomicInteger();
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) {
                dialCount.incrementAndGet();
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                Thread.currentThread().interrupt();
                try {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
                    Assert.assertEquals("request_cancelled", res.reason());
                    Assert.assertEquals("interrupted caller must not dial endpoints", 0, dialCount.get());
                } finally {
                    Thread.interrupted();
                }
            }
        }
    }

    @Test
    public void testManagedHealthClassificationAndUpgrade503UnsupportedConfigurationIsNonRetriable() throws Exception {
        // Verify QwpConnectionHealthTracker classifies managed exceptions accurately.
        long now = 1_000L;
        ConnectionHealth.Failure f401 = QwpConnectionHealthTracker.classify(
                new QwpManagedHandshakeRefusedException(401, "unauthenticated", null, false, "denied"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.AUTH_REJECTED, f401.getFailureClass());
        Assert.assertEquals(401, f401.getStatusCode());

        ConnectionHealth.Failure f409 = QwpConnectionHealthTracker.classify(
                new QwpManagedHandshakeRefusedException(409, "superseded", "grant", true, "superseded"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.ROLE_REJECTED, f409.getFailureClass());
        Assert.assertEquals(409, f409.getStatusCode());

        ConnectionHealth.Failure f503 = QwpConnectionHealthTracker.classify(
                new QwpManagedHandshakeRefusedException(503, "unsupported_configuration", null, false, "small buf"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.OTHER, f503.getFailureClass());
        Assert.assertEquals(503, f503.getStatusCode());

        ConnectionHealth.Failure fDiscRefused = QwpConnectionHealthTracker.classify(
                new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized", "refused"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.AUTH_REJECTED, fDiscRefused.getFailureClass());

        ConnectionHealth.Failure fDiscAuthority = QwpConnectionHealthTracker.classify(
                new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "authority_mismatch", "wrong authority"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.ROLE_REJECTED, fDiscAuthority.getFailureClass());

        ConnectionHealth.Failure fDiscInvalid = QwpConnectionHealthTracker.classify(
                new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "invalid_message", "bad request"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.OTHER, fDiscInvalid.getFailureClass());

        ConnectionHealth.Failure fNoActive = QwpConnectionHealthTracker.classify(
                new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "draining", "no active"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.ROLE_REJECTED, fNoActive.getFailureClass());

        ConnectionHealth.Failure fQuorum = QwpConnectionHealthTracker.classify(
                new QwpManagedDiscoveryUnavailableException(
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable", "down"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.TRANSPORT, fQuorum.getFailureClass());

        ConnectionHealth.Failure fProto = QwpConnectionHealthTracker.classify(
                new ManagedProtocolException(ManagedProtocolException.Kind.TERM_REGRESSION, "term regressed"), now);
        Assert.assertEquals(ConnectionHealth.FailureClass.OTHER, fProto.getFailureClass());

        TestUtils.assertMemoryLeak(() -> {
            final DefaultHttpClientConfiguration cfg = new DefaultHttpClientConfiguration() {
                @Override
                public int getInitialRequestBufferSize() {
                    return 16_384;
                }

                @Override
                public int getResponseBufferSize() {
                    return 16_384;
                }
            };
            final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9000);

            // 1. 503 + X-QuestDB-Error-Code: unsupported_configuration must be NON-RETRIABLE.
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 503 Service Unavailable\r\n"
                            + "Connection: close\r\n"
                            + "X-QuestDB-Error-Code: unsupported_configuration\r\n"
                            + "Content-Length: 4\r\n\r\nfail",
                    503,
                    "unsupported_configuration",
                    false
            );

            // 2. 503 + X-QuestDB-Error-Code: authority_unavailable remains RETRIABLE.
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 503 Service Unavailable\r\n"
                            + "Connection: close\r\n"
                            + "X-QuestDB-Error-Code: authority_unavailable\r\n"
                            + "Content-Length: 4\r\n\r\nwait",
                    503,
                    "authority_unavailable",
                    true
            );

            // 3. HTTP 429 Too Many Requests on managed QWP upgrade MUST be RETRIABLE ("capacity_exhausted")
            //    so failover reconnect storms never quarantine store-and-forward slots.
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 429 Too Many Requests\r\n"
                            + "Connection: close\r\n"
                            + "Content-Length: 4\r\n\r\nbusy",
                    429,
                    "capacity_exhausted",
                    true
            );

            // 4. Spoofed unanchored header containing "X-QWP-Durable-Ack: enabled" alongside a wrong
            //    real X-QWP-Durable-Ack header on 101 must be rejected as unsupported_configuration,
            //    while a benign prefixed header ahead of a valid X-QWP-Durable-Ack: enabled must sync
            //    isServerDurableAckEnabled() == true.
            assertManaged101SpoofedDurableAckRejected(cfg, binding);
            assertManaged101PrefixedHeaderSyncsDurableAckEnabled(cfg, binding);

            // 5. Seam-2 preflight, non-101 refusal/auth, and 101 anti-downgrade / binding-mismatch coverage:
            //    5a. Undersized header buffer (< 16 KiB) in setQwpManagedBinding -> non-retriable unsupported_configuration.
            final DefaultHttpClientConfiguration smallCfg = new DefaultHttpClientConfiguration() {
                @Override
                public int getInitialRequestBufferSize() {
                    return 8_192;
                }

                @Override
                public int getResponseBufferSize() {
                    return 8_192;
                }
            };
            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(smallCfg)) {
                try {
                    ws.setQwpManagedBinding(binding);
                    Assert.fail("undersized header capacity must be rejected");
                } catch (QwpManagedHandshakeRefusedException e) {
                    Assert.assertEquals(0, e.getStatusCode());
                    Assert.assertEquals("unsupported_configuration", e.getErrorCode());
                    Assert.assertFalse(e.isRetriable());
                }
            }

            //    5b. Missing or local-only durable-ack tiers preflight in upgrade() -> non-retriable unsupported_configuration.
            int[] badTiers = new int[]{DurableAckTiers.NONE, DurableAckTiers.LOCAL};
            for (int i = 0; i < badTiers.length; i++) {
                try (ServerSocket ss = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
                     WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                    ws.setQwpManagedBinding(binding);
                    ws.setQwpDurableAckTiers(badTiers[i]);
                    ws.connect("127.0.0.1", ss.getLocalPort());
                    try {
                        ws.upgrade("/write/v4", null);
                        Assert.fail("non-replicated durable-ack tiers must be rejected before upgrade I/O");
                    } catch (QwpManagedHandshakeRefusedException e) {
                        Assert.assertEquals(0, e.getStatusCode());
                        Assert.assertEquals("unsupported_configuration", e.getErrorCode());
                        Assert.assertEquals("durable_ack", e.getMismatchField());
                        Assert.assertFalse(e.isRetriable());
                    }
                }
            }

            //    5c. HTTP 302 redirect on managed QWP upgrade -> non-retriable not_authorized.
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 302 Found\r\n"
                            + "Location: wss://evil.example:9443/write/v4\r\n"
                            + "Content-Length: 0\r\n\r\n",
                    302,
                    "not_authorized",
                    false
            );

            //    5d. HTTP 409 without X-QuestDB-Error-Code defaults to retriable "superseded".
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 409 Conflict\r\n"
                            + "Connection: close\r\n"
                            + "Content-Length: 0\r\n\r\n",
                    409,
                    "superseded",
                    true
            );

            //    5e. HTTP 401 and 403 fall through as WebSocketUpgradeException (preserving token-refresh path).
            assertManagedUpgradeAuthFallsThrough(cfg, binding, 401, "Unauthorized");
            assertManagedUpgradeAuthFallsThrough(cfg, binding, 403, "Forbidden");

            //    5f. HTTP 101 anti-downgrade & binding mismatch checks (including ownedBy set on client,
            //        proving managed format check runs BEFORE ownedBy mismatch).
            assertManaged101CustomResponseRejected(
                    cfg,
                    binding,
                    "team_a",
                    "X-QWP-Durable-Ack: enabled\r\n",
                    "unsupported_format",
                    "format",
                    true
            );
            assertManaged101CustomResponseRejected(
                    cfg,
                    binding,
                    null,
                    "X-QWP-Managed-Format: mc/1\r\nX-QWP-Durable-Ack: enabled\r\n",
                    "stale_incarnation",
                    "binding",
                    true
            );
            ManagedBinding wrongRevBinding = bindingFor(NODE_A, 1L, 99L, 9000);
            assertManaged101CustomResponseRejected(
                    cfg,
                    binding,
                    null,
                    "X-QWP-Managed-Format: mc/1\r\n"
                            + "X-QWP-Durable-Ack: enabled\r\n"
                            + "X-QWP-Managed-Binding: " + wrongRevBinding.base64UrlBinding() + "\r\n",
                    "stale_incarnation",
                    "endpoint_revision",
                    true
            );
            assertManaged101CustomResponseRejected(
                    cfg,
                    binding,
                    null,
                    "X-QWP-Managed-Format: mc/1\r\n"
                            + "X-QWP-Managed-Format: mc/1\r\n"
                            + "X-QWP-Durable-Ack: enabled\r\n"
                            + "X-QWP-Managed-Binding: " + binding.base64UrlBinding() + "\r\n",
                    "invalid_message",
                    "X-QWP-Managed-Format",
                    true
            );
        });
    }

    @Test
    public void testMtlsSecurityFailuresRejected() throws Exception {
        // 1. Untrusted server CA
        try (MockDiscoveryServer rogue = new MockDiscoveryServer(untrustedServerContext, false, new ServerHandler() {
            @Override
            public void handle(ServerSession session) {
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(rogue.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(3_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
            }
        }

        // 2. Wrong expected SAN
        try (MockDiscoveryServer good = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) {
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(good.port(), "wrong-coord.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(3_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
            }
        }

        // 3. Client missing client certificate against mTLS-requiring server
        try (MockDiscoveryServer mtlsOnly = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) {
            }
        })) {
            CoordinatorDiscoveryConfig noCertCfg = CoordinatorDiscoveryConfig.builder(SCOPE, clientNoKeyContext)
                    .expectedDatabaseId(DATABASE_ID)
                    .addEndpoint("wss://127.0.0.1:" + mtlsOnly.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("no-cert-client")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(noCertCfg)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(3_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
            }
        }
    }

    @Test
    public void testProtocolViolationsRejected() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);

        // 1. Unavailable smuggling a non-null binding
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "unavailable", null, bindingA, "authority_unavailable"));
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult r = client.lookupFresh(3_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, r.outcome());
                Assert.assertNull(r.binding());
            }
        }

        // 2. X-QuestDB-Authority mismatch on 101
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                        + "Upgrade: websocket\r\n"
                        + "Connection: Upgrade\r\n"
                        + "Sec-WebSocket-Accept: " + accept + "\r\n"
                        + "X-QuestDB-Authority: 01960000-0000-7000-8000-ffffffffffff\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, client.lookupFresh(3_000L).outcome());
            }
        }

        // 3. Oversized HTTP response headers (> 16 KiB)
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                StringBuilder sb = new StringBuilder(20_000);
                sb.append("HTTP/1.1 101 Switching Protocols\r\n")
                        .append("Upgrade: websocket\r\n")
                        .append("Connection: Upgrade\r\n")
                        .append("Sec-WebSocket-Accept: ").append(accept).append("\r\n");
                char[] pad = new char[500];
                Arrays.fill(pad, 'a');
                String padStr = new String(pad);
                for (int i = 0; i < 40; i++) {
                    sb.append("X-Pad-").append(i).append(": ").append(padStr).append("\r\n");
                }
                sb.append("\r\n");
                out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, client.lookupFresh(3_000L).outcome());
            }
        }

        // 4. Malformed WS frames: masked server frame, non-zero RSV, binary frame, fragmented Ping
        byte[][] badFrames = new byte[][]{
                // Masked server text frame (RFC 6455 §5.1 forbids masking server->client)
                new byte[]{(byte) 0x81, (byte) 0x82, 0x01, 0x02, 0x03, 0x04, 0x7A, 0x7F},
                // Non-zero RSV1 bit
                new byte[]{(byte) 0xC1, 0x02, '{', '}'},
                // Binary opcode (mc/1 discovery is JSON text only)
                new byte[]{(byte) 0x82, 0x02, 0x00, 0x01},
                // Fragmented control frame (Ping with FIN=0)
                new byte[]{0x09, 0x00}
        };
        for (int i = 0; i < badFrames.length; i++) {
            final byte[] rawBad = badFrames[i];
            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                @Override
                public void handle(ServerSession session) throws IOException {
                    session.readClientTextFrame();
                    session.out.write(rawBad);
                    session.out.flush();
                }
            })) {
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                    Assert.assertEquals("bad frame #" + i + " must fail lookup",
                            ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE,
                            client.lookupFresh(3_000L).outcome());
                }
            }
        }

        // 5. Empty CONTINUATION frame flood (> 1,024 fragments) followed by a valid fin=true ACTIVE reply
        //    MUST be rejected as UNAVAILABLE (proves fragment cap triggers rather than hitting EOF or reassembling).
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendRaw(encodeServerFrame(false, 0x1, new byte[0]));
                byte[] emptyCont = encodeServerFrame(false, 0x0, new byte[0]);
                for (int i = 0; i < 1_024; i++) {
                    session.sendRaw(emptyCont);
                }
                // Fragment #1,026 carries a valid ACTIVE reply; without the fragment cap, lookupFresh would return ACTIVE.
                byte[] validJson = lookupReplyJson(reqId, "active", cursor(1L, 99L), bindingA, "active")
                        .getBytes(StandardCharsets.UTF_8);
                session.sendRaw(encodeServerFrame(true, 0x0, validJson));
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertEquals("fragment count exceeding 1,024 must be rejected even if followed by valid JSON",
                        ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
            }
        }

        // 6. Slow-drip HTTP upgrade response headers must be bounded by the wall-clock lookup deadline.
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                byte[] partial = "HTTP/1.1 101 Switching Protocols\r\nX-Slow: ".getBytes(StandardCharsets.US_ASCII);
                out.write(partial);
                out.flush();
                // Trickle 1 byte every 80 ms for > 2s; wall-clock deadline is 300 ms.
                for (int i = 0; i < 30; i++) {
                    try {
                        Thread.sleep(80L);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    out.write('a');
                    out.flush();
                }
            }
        }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                long t0 = System.nanoTime();
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(300L);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE, res.outcome());
                Assert.assertEquals("request_timeout", res.reason());
                Assert.assertTrue("slow-drip headers must obey wall-clock deadline (< 1500 ms), took " + elapsedMs + " ms",
                        elapsedMs < 1_500L);
            }
        }

        // 7. ACTIVE lookup or watch snapshot carrying cursor.database_id == null MUST be rejected
        //    even when expectedDatabaseId == null (prevents silent cross-database retargeting).
        final ManagedCursor nullDbCursor = new ManagedCursor(AUTHORITY_ID, null, 1L, 1L, 50L);
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqText = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "active", nullDbCursor, bindingA, "active"));
            }
        })) {
            CoordinatorDiscoveryConfig noExpectedDbCfg = CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                    .addEndpoint("wss://127.0.0.1:" + server.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("ingest-client-1")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(noExpectedDbCfg)) {
                Assert.assertEquals("ACTIVE reply with null cursor.database_id must be rejected",
                        ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE,
                        client.lookupFresh(3_000L).outcome());
            }
        }
        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(SCOPE, null, 5_000L);
        try {
            sm.onSnapshot(nullDbCursor, ManagedDiscoveryClient.WatchProjection.active(bindingA), System.nanoTime());
            Assert.fail("ACTIVE watch snapshot with null cursor.database_id must throw DATABASE_MISMATCH");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_MISMATCH, e.getKind());
        }

        // 8. Conflicting watch snapshot at a duplicate cursor index (including across resnapshot)
        //    MUST throw CONFLICTING_HISTORY rather than silently overwriting the committed view.
        CoordinatorWatchStateMachine smDup = new CoordinatorWatchStateMachine(SCOPE, DATABASE_ID, 5_000L);
        ManagedCursor c60 = cursor(1L, 60L);
        smDup.onSnapshot(c60, ManagedDiscoveryClient.WatchProjection.active(bindingA), System.nanoTime());
        smDup.onResnapshotRequired();
        try {
            smDup.onSnapshot(c60, ManagedDiscoveryClient.WatchProjection.noActive("forked"), System.nanoTime());
            Assert.fail("conflicting duplicate-cursor resnapshot must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        try {
            smDup.validateResumeAttachSnapshot(c60, ManagedDiscoveryClient.WatchProjection.noActive("forked"));
            Assert.fail("conflicting duplicate-cursor resume attach snapshot must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }

        // 9. Pre-init resume_after (cursor.database_id == null) with pinned expectedDatabaseId != null
        //    must attach fresh (resume_after=null) so C5 strict cursor-scope validation never rejects it.
        final AtomicReference<Object> capturedResumeAfter = new AtomicReference<Object>("UNSET");
        final CountDownLatch preInitAttached = new CountDownLatch(1);
        final CountDownLatch preInitRelease = new CountDownLatch(1);
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                @SuppressWarnings("unchecked")
                Map<String, Object> payload = (Map<String, Object>) req.get("payload");
                capturedResumeAfter.set(payload.get("resume_after"));
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 61L), activeProjectionMap(bindingA)));
                try {
                    preInitRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.WatchHandle h = client.watch(
                        nullDbCursor,
                        new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                                if (cursor.index() == 61L) {
                                    preInitAttached.countDown();
                                }
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                            }

                            @Override
                            public void onViewStale(long silenceMillis) {
                            }
                        }
                );
                try {
                    Assert.assertTrue("pre-init resume watch must attach cleanly",
                            preInitAttached.await(5, TimeUnit.SECONDS));
                    Assert.assertNull("pre-init cursor with pinned expectedDatabaseId must send resume_after=null",
                            capturedResumeAfter.get());
                } finally {
                    h.close();
                    preInitRelease.countDown();
                }
            }
        }
    }

    @Test
    public void testWatchSnapshotEventsDuplicatesRestartBrokenChainOverflowAndStaleUnderPings() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, 9444);
        final AtomicInteger connectionCount = new AtomicInteger(0);
        final AtomicInteger pongsReceived = new AtomicInteger(0);
        final CountDownLatch staleVerified = new CountDownLatch(1);
        final CountDownLatch allowPostStaleEvent = new CountDownLatch(1);

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                int connNum = connectionCount.incrementAndGet();
                String text = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(text.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");

                if (connNum == 1) {
                    // Snapshot -> Event(c2) -> Duplicate(c2) -> Stream restart (stream-2) forcing resnapshot
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 1L), activeProjectionMap(bindingA)));
                    session.sendText(eventFrameJson("stream-1", cursor(1L, 1L), cursor(1L, 2L), noActiveProjectionMap("draining")));
                    // Exact duplicate cursor: must be silently ignored by state machine
                    session.sendText(eventFrameJson("stream-1", cursor(1L, 1L), cursor(1L, 2L), noActiveProjectionMap("draining")));
                    // Different stream_id -> continuity break -> forces resnapshot!
                    session.sendText(eventFrameJson("stream-2", cursor(1L, 2L), cursor(1L, 3L), activeProjectionMap(bindingB)));
                } else if (connNum == 2) {
                    // Broken predecessor chain -> forces resnapshot
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 3L), activeProjectionMap(bindingB)));
                    session.sendText(eventFrameJson("stream-2", cursor(1L, 2L), cursor(1L, 4L), noActiveProjectionMap("gap")));
                } else if (connNum == 3) {
                    // Explicit ResnapshotRequired (watch_overflow)
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 4L), noActiveProjectionMap("gap")));
                    session.sendText(resnapshotFrameJson("watch_overflow"));
                } else {
                    // Conn 4: Send snapshot, then pump WS Pings while staying silent on discovery events
                    // so staleness fires despite active Ping/Pong heartbeats; then deliver fresh event to clear staleness.
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 5L), activeProjectionMap(bindingB)));
                    long pingDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (System.nanoTime() < pingDeadline && allowPostStaleEvent.getCount() > 0) {
                        session.sendPing(new byte[]{1, 2, 3});
                        if (session.tryReadClientPong(100)) {
                            pongsReceived.incrementAndGet();
                        }
                        try {
                            if (allowPostStaleEvent.await(40, TimeUnit.MILLISECONDS)) {
                                break;
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                    session.sendText(eventFrameJson("stream-4", cursor(1L, 5L), cursor(1L, 6L), noActiveProjectionMap("recovered")));
                    // Keep socket alive until test closes watch
                    try {
                        staleVerified.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = singleEndpointConfig(server.port(), "coord-1.internal", 250L);
            final List<ManagedCursor> deliveredCursors = new CopyOnWriteArrayList<ManagedCursor>();
            final List<String> resnapshotReasons = new CopyOnWriteArrayList<String>();
            final CountDownLatch staleTriggered = new CountDownLatch(1);
            final CountDownLatch finalEventDelivered = new CountDownLatch(1);
            final CountDownLatch overflowObserved = new CountDownLatch(1);

            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        deliveredCursors.add(cursor);
                        if (cursor.index() == 6L) {
                            finalEventDelivered.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshotReasons.add(reason);
                        if ("watch_overflow".equals(reason)) {
                            overflowObserved.countDown();
                        }
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                        staleTriggered.countDown();
                    }
                });
                try {
                    Assert.assertTrue("watch_overflow must trigger resnapshot", overflowObserved.await(10, TimeUnit.SECONDS));
                    Assert.assertTrue("watch must become stale under WS Ping/Pong silence", staleTriggered.await(10, TimeUnit.SECONDS));
                    Assert.assertTrue("isViewStale() must be true during discovery silence", handle.isViewStale());
                    Assert.assertTrue("client must have answered server Pings with Pongs", pongsReceived.get() > 0);

                    allowPostStaleEvent.countDown();
                    Assert.assertTrue("fresh committed event must be delivered", finalEventDelivered.await(10, TimeUnit.SECONDS));
                    Assert.assertFalse("isViewStale() must clear once a committed event arrives", handle.isViewStale());

                    // Verify duplicate cursor(1, 2) was delivered only once
                    int countIdx2 = 0;
                    for (int i = 0; i < deliveredCursors.size(); i++) {
                        if (deliveredCursors.get(i).index() == 2L) {
                            countIdx2++;
                        }
                    }
                    Assert.assertEquals("duplicate cursor must be suppressed", 1, countIdx2);
                    Assert.assertTrue("resnapshot reasons must include stream_continuity_broken and watch_overflow: " + resnapshotReasons,
                            resnapshotReasons.contains("stream_continuity_broken") && resnapshotReasons.contains("watch_overflow"));
                } finally {
                    staleVerified.countDown();
                    handle.close();
                }
            }
        }
    }

    @Test
    public void testWatchProtocolViolationNotifiesResnapshotListener() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, 9444);
        final CountDownLatch protocolResnapshotNotified = new CountDownLatch(1);
        final CountDownLatch fifthConnAttached = new CountDownLatch(1);
        final CountDownLatch serverRelease = new CountDownLatch(1);
        final List<String> resnapshotReasons = new CopyOnWriteArrayList<String>();
        final AtomicInteger connCount = new AtomicInteger();

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                int c = connCount.incrementAndGet();
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 16_384);
                String reqId = (String) req.get("request_id");
                if (c == 1) {
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 10L), activeProjectionMap(bindingA)));
                    // Duplicate cursor with conflicting projection triggers ManagedProtocolException(CONFLICTING_HISTORY).
                    session.sendText(eventFrameJson("stream-1", cursor(1L, 9L), cursor(1L, 10L), activeProjectionMap(bindingB)));
                } else if (c == 2) {
                    // Illegal ACTIVE lookup reply on watch attach must be rejected (and must NOT spam another resnapshot notification).
                    session.sendText(lookupReplyJson(reqId, "active", cursor(1L, 10L), bindingA, "active"));
                } else if (c == 3) {
                    // C5 unavailable attach reply during outage must NOT spam duplicate resnapshot notifications.
                    session.sendText(lookupReplyJson(reqId, "unavailable", null, null, "authority_unavailable"));
                } else if (c == 4) {
                    // Abrupt close before attach must NOT spam another watch_disconnected notification.
                } else {
                    session.sendText(snapshotFrameJson(reqId, cursor(1L, 10L), activeProjectionMap(bindingA)));
                    try {
                        serverRelease.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                }
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        if (connCount.get() >= 5) {
                            fifthConnAttached.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshotReasons.add(reason);
                        if ("protocol_error".equals(reason)) {
                            protocolResnapshotNotified.countDown();
                        }
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("ManagedProtocolException on watch stream must notify listener with protocol_error, got: " + resnapshotReasons,
                            protocolResnapshotNotified.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("watch must reject illegal ACTIVE/unavailable attaches and re-attach cleanly on conn 5",
                            fifthConnAttached.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(
                            "consecutive failed reconnects (including C5 unavailable) before re-attach must NOT spam duplicate resnapshot notifications: " + resnapshotReasons,
                            1,
                            resnapshotReasons.size()
                    );
                } finally {
                    handle.close();
                    serverRelease.countDown();
                }
            }
        }
    }

    @Test
    public void testWatchAttachDelayBeyondOneSecondReadSliceSucceedsWithinBudget() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        final AtomicInteger connectAttempts = new AtomicInteger();
        final CountDownLatch attached = new CountDownLatch(1);
        final CountDownLatch serverRelease = new CountDownLatch(1);
        final List<String> resnapshots = new CopyOnWriteArrayList<String>();

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                connectAttempts.incrementAndGet();
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 65_536);
                String reqId = (String) req.get("request_id");
                // Delay beyond the 1_000 ms internal read slice, well within the 10 s attach deadline.
                try {
                    Thread.sleep(1_300L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 1L), activeProjectionMap(bindingA)));
                try {
                    serverRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        if (cursor.index() == 1L) {
                            attached.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshots.add(reason);
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("delayed watch snapshot within 10s budget must attach cleanly",
                            attached.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals("must attach on first connection without 1s read-slice timeout",
                            1, connectAttempts.get());
                    Assert.assertTrue("no premature watch_disconnected expected: " + resnapshots,
                            resnapshots.isEmpty());
                } finally {
                    handle.close();
                    serverRelease.countDown();
                }
            }
        }
    }

    @Test
    public void testWatchAttachFailureUsesExponentialBackoff() throws Exception {
        final int targetAttempts = 4;
        final long[] attemptNanos = new long[targetAttempts];
        final AtomicInteger connectAttempts = new AtomicInteger();
        final CountDownLatch reachedTarget = new CountDownLatch(targetAttempts);
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                int idx = connectAttempts.getAndIncrement();
                if (idx < targetAttempts) {
                    attemptNanos[idx] = System.nanoTime();
                    reachedTarget.countDown();
                }
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 65_536);
                String reqId = (String) req.get("request_id");
                session.sendText(lookupReplyJson(reqId, "unavailable", null, null, "authority_unavailable"));
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("expected 4 attach attempts within 10s", reachedTarget.await(10, TimeUnit.SECONDS));
                } finally {
                    handle.close();
                }
                // Initial backoff is 50 ms -> 100 ms -> 200 ms (>= 350 ms nominal across 3 gaps).
                // Allow modest scheduling slack while still failing immediately on a tight spin loop.
                long totalGapMs = TimeUnit.NANOSECONDS.toMillis(attemptNanos[3] - attemptNanos[0]);
                long thirdGapMs = TimeUnit.NANOSECONDS.toMillis(attemptNanos[3] - attemptNanos[2]);
                Assert.assertTrue(
                        "expected exponential backoff total >= 250 ms across 3 retries, got " + totalGapMs + " ms",
                        totalGapMs >= 250L
                );
                Assert.assertTrue(
                        "expected 3rd backoff gap >= 120 ms (nominal 200 ms), got " + thirdGapMs + " ms",
                        thirdGapMs >= 120L
                );
            }
        }
    }

    @Test
    public void testWatchCloseAbortsInFlightTlsHandshakePromptly() throws Exception {
        final CountDownLatch socketAccepted = new CountDownLatch(1);
        final CountDownLatch releaseServer = new CountDownLatch(1);
        try (final ServerSocket silentListener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            Thread acceptor = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = silentListener.accept()) {
                        socketAccepted.countDown();
                        releaseServer.await(10, TimeUnit.SECONDS);
                    } catch (Exception ignored) {
                    }
                }
            }, "silent-tls-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(silentListener.getLocalPort(), "coord-1.internal", 5_000L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                Assert.assertTrue("watch thread should initiate TCP connect", socketAccepted.await(5, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                handle.close();
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue(
                        "watch close must abort in-flight TLS handshake promptly (< 1000 ms), took " + elapsedMs + " ms",
                        elapsedMs < 1_000L
                );
            } finally {
                releaseServer.countDown();
                acceptor.join(2_000L);
            }
        }
    }

    @Test
    public void testWatchMidFrameSocketTimeoutAndInterleavedPingBetweenFragments() throws Exception {
        final ManagedBinding b10 = bindingFor(NODE_A, 1L, 1L, 9010);
        final ManagedBinding b11 = bindingFor(NODE_A, 1L, 2L, 9011);
        final ManagedBinding b12 = bindingFor(NODE_B, 2L, 3L, 9012);
        final CountDownLatch delivered12 = new CountDownLatch(1);
        final CountDownLatch serverRelease = new CountDownLatch(1);
        final List<Long> deliveredIndices = new CopyOnWriteArrayList<Long>();
        final List<String> resnapshots = new CopyOnWriteArrayList<String>();
        final AtomicBoolean pongReceived = new AtomicBoolean(false);

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 65_536);
                String reqId = (String) req.get("request_id");
                session.sendText(snapshotFrameJson(reqId, cursor(1, 10), activeProjectionMap(b10)));

                // 1. Send event 11 split across a >pollSliceMs pause so client hits SocketTimeoutException mid-frame.
                String ev11 = eventFrameJson("stream-frag", cursor(1, 10), cursor(1, 11), activeProjectionMap(b11));
                byte[] wire11 = encodeServerFrame(true, 0x1, ev11.getBytes(StandardCharsets.UTF_8));
                session.sendRaw(wire11, 0, 5);
                try {
                    Thread.sleep(150L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                session.sendRaw(wire11, 5, wire11.length - 5);

                // 2. Send event 12 as two TEXT/CONTINUATION fragments with an interleaved PING between them.
                byte[] ev12Bytes = eventFrameJson("stream-frag", cursor(1, 11), cursor(1, 12), activeProjectionMap(b12))
                        .getBytes(StandardCharsets.UTF_8);
                int mid = ev12Bytes.length / 2;
                session.sendRaw(encodeServerFrame(false, 0x1, Arrays.copyOfRange(ev12Bytes, 0, mid)));
                session.sendPing("mid-frag".getBytes(StandardCharsets.US_ASCII));
                pongReceived.set(session.tryReadClientPong(5_000));
                session.sendRaw(encodeServerFrame(true, 0x0, Arrays.copyOfRange(ev12Bytes, mid, ev12Bytes.length)));

                try {
                    serverRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            // staleThresholdMillis = 200 -> pollSliceMs = 50 ms so 150 ms pause forces mid-frame SocketTimeoutException.
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 200L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        deliveredIndices.add(cursor.index());
                        if (cursor.index() == 12L) {
                            delivered12.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshots.add(reason);
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("events 11 and 12 must be delivered cleanly", delivered12.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(Arrays.asList(10L, 11L, 12L), deliveredIndices);
                    Assert.assertTrue("no resnapshot/desync expected: " + resnapshots, resnapshots.isEmpty());
                    Assert.assertTrue("interleaved PING must be answered with PONG", pongReceived.get());
                } finally {
                    handle.close();
                    serverRelease.countDown();
                }
            }
        }
    }

    @Test
    public void testWatchResumeAfterDeliversReplayedEventsWithoutIndexRegression() throws Exception {
        final ManagedBinding b15 = bindingFor(NODE_A, 1L, 1L, 9015);
        final ManagedBinding b20 = bindingFor(NODE_A, 1L, 2L, 9020);
        final ManagedBinding b25 = bindingFor(NODE_B, 2L, 3L, 9025);
        final CountDownLatch delivered25 = new CountDownLatch(1);
        final CountDownLatch serverRelease = new CountDownLatch(1);
        final List<Long> deliveredIndices = new CopyOnWriteArrayList<Long>();
        final List<String> resnapshots = new CopyOnWriteArrayList<String>();

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 65_536);
                String reqId = (String) req.get("request_id");
                // C5/C3 attach protocol: sends current snapshot at cursor 20 first, followed immediately
                // by replayed WatchFrame::Event frames chaining from resume_after (10 -> 15 -> 20) and live event 25.
                session.sendText(snapshotFrameJson(reqId, cursor(1, 20), activeProjectionMap(b20)));
                session.sendText(eventFrameJson("stream-resume", cursor(1, 10), cursor(1, 15), activeProjectionMap(b15)));
                session.sendText(eventFrameJson("stream-resume", cursor(1, 15), cursor(1, 20), activeProjectionMap(b20)));
                session.sendText(eventFrameJson("stream-resume", cursor(1, 20), cursor(1, 25), activeProjectionMap(b25)));
                try {
                    serverRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L)
            )) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(cursor(1, 10), new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                        deliveredIndices.add(cursor.index());
                        if (cursor.index() == 25L) {
                            delivered25.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshots.add(reason);
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("replayed and live events must be delivered", delivered25.await(10, TimeUnit.SECONDS));
                    Assert.assertEquals(Arrays.asList(15L, 20L, 25L), deliveredIndices);
                    Assert.assertTrue("resume replay must not trigger INDEX_REGRESSION/resnapshot: " + resnapshots, resnapshots.isEmpty());
                } finally {
                    handle.close();
                    serverRelease.countDown();
                }
            }
        }
    }

    @Test
    public void testWatchResumeSubscribeWithNullExpectedDatabaseIdCarriesCursorDatabaseId() throws Exception {
        final AtomicReference<Object> capturedDatabaseId = new AtomicReference<Object>();
        final CountDownLatch requestReceived = new CountDownLatch(1);
        final ManagedBinding b20 = bindingFor(NODE_A, 1L, 2L, 9020);

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqJson = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 65_536);
                @SuppressWarnings("unchecked")
                Map<String, Object> payload = (Map<String, Object>) req.get("payload");
                capturedDatabaseId.set(payload.get("database_id"));
                requestReceived.countDown();
                String reqId = (String) req.get("request_id");
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 20L), activeProjectionMap(b20)));
            }
        })) {
            CoordinatorDiscoveryConfig cfgNoExpectedDb = CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                    .addEndpoint("wss://127.0.0.1:" + server.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("ingest-client-1")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfgNoExpectedDb)) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(cursor(1L, 10L), new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                    }
                });
                try {
                    Assert.assertTrue("watch subscribe request must be sent", requestReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals("subscribe database_id must match bound resume_after.database_id",
                            DATABASE_ID, capturedDatabaseId.get());
                } finally {
                    handle.close();
                }
            }
        }
    }

    private static Map<String, Object> activeProjectionMap(ManagedBinding binding) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("binding", binding.toJsonMap());
        m.put("outcome", "active");
        return m;
    }

    private static void assertManagedUpgradeRefusal(
            DefaultHttpClientConfiguration cfg,
            ManagedBinding binding,
            final String rawResponse,
            int expectedStatus,
            String expectedCode,
            boolean expectedRetriable
    ) throws Exception {
        try (final ServerSocket serverSocket = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            Thread responder = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(5_000);
                        InputStream in = s.getInputStream();
                        int state = 0;
                        while (state < 4) {
                            int b = in.read();
                            if (b < 0) {
                                break;
                            }
                            if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                                    || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                                state++;
                            } else {
                                state = (b == '\r') ? 1 : 0;
                            }
                        }
                        s.getOutputStream().write(rawResponse.getBytes(StandardCharsets.US_ASCII));
                        s.getOutputStream().flush();
                    } catch (IOException ignored) {
                    }
                }
            }, "mock-qwp-upgrade-refuse");
            responder.setDaemon(true);
            responder.start();

            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                ws.setQwpDurableAckTiers(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE);
                ws.setQwpManagedBinding(binding);
                ws.connect("127.0.0.1", serverSocket.getLocalPort());
                try {
                    ws.upgrade("/write/v4", null);
                    Assert.fail("expected QwpManagedHandshakeRefusedException");
                } catch (QwpManagedHandshakeRefusedException e) {
                    Assert.assertEquals(expectedStatus, e.getStatusCode());
                    Assert.assertEquals(expectedCode, e.getErrorCode());
                    Assert.assertEquals(expectedRetriable, e.isRetriable());
                }
            } finally {
                responder.join(2_000L);
            }
        }
    }

    private static void assertManaged101SpoofedDurableAckRejected(
            DefaultHttpClientConfiguration cfg,
            ManagedBinding binding
    ) throws Exception {
        try (final ServerSocket serverSocket = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            Thread responder = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(5_000);
                        BufferedInputStream in = new BufferedInputStream(s.getInputStream());
                        ByteArrayOutputStream reqBuf = new ByteArrayOutputStream();
                        int state = 0;
                        while (state < 4) {
                            int b = in.read();
                            if (b < 0) {
                                break;
                            }
                            reqBuf.write(b);
                            if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                                    || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                                state++;
                            } else {
                                state = (b == '\r') ? 1 : 0;
                            }
                        }
                        String reqText = new String(reqBuf.toByteArray(), StandardCharsets.US_ASCII);
                        String secKey = null;
                        for (String line : reqText.split("\r\n")) {
                            if (line.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, 18)) {
                                secKey = line.substring(18).trim();
                            }
                        }
                        String accept = secKey == null ? "" : computeWebSocketAccept(secKey);
                        String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                                + "Upgrade: websocket\r\n"
                                + "Connection: Upgrade\r\n"
                                + "Sec-WebSocket-Accept: " + accept + "\r\n"
                                + "X-QWP-Managed-Format: mc/1\r\n"
                                + "X-QWP-Managed-Binding: " + binding.base64UrlBinding() + "\r\n"
                                + "X-Fake-X-QWP-Durable-Ack: enabled\r\n"
                                + "X-QWP-Durable-Ack: local\r\n\r\n";
                        s.getOutputStream().write(resp.getBytes(StandardCharsets.US_ASCII));
                        s.getOutputStream().flush();
                    } catch (Exception ignored) {
                    }
                }
            }, "mock-qwp-spoof-durable-ack");
            responder.setDaemon(true);
            responder.start();

            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                ws.setQwpDurableAckTiers(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE);
                ws.setQwpManagedBinding(binding);
                ws.connect("127.0.0.1", serverSocket.getLocalPort());
                try {
                    ws.upgrade("/write/v4", null);
                    Assert.fail("spoofed unanchored X-QWP-Durable-Ack must be rejected");
                } catch (QwpManagedHandshakeRefusedException e) {
                    Assert.assertEquals(101, e.getStatusCode());
                    Assert.assertEquals("unsupported_configuration", e.getErrorCode());
                    Assert.assertEquals("durable_ack", e.getMismatchField());
                    Assert.assertTrue(e.isRetriable());
                }
            } finally {
                responder.join(2_000L);
            }
        }
    }

    private static void assertManaged101PrefixedHeaderSyncsDurableAckEnabled(
            DefaultHttpClientConfiguration cfg,
            ManagedBinding binding
    ) throws Exception {
        try (final ServerSocket serverSocket = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            Thread responder = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(5_000);
                        BufferedInputStream in = new BufferedInputStream(s.getInputStream());
                        ByteArrayOutputStream reqBuf = new ByteArrayOutputStream();
                        int state = 0;
                        while (state < 4) {
                            int b = in.read();
                            if (b < 0) {
                                break;
                            }
                            reqBuf.write(b);
                            if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                                    || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                                state++;
                            } else {
                                state = (b == '\r') ? 1 : 0;
                            }
                        }
                        String reqText = new String(reqBuf.toByteArray(), StandardCharsets.US_ASCII);
                        String secKey = null;
                        for (String line : reqText.split("\r\n")) {
                            if (line.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, 18)) {
                                secKey = line.substring(18).trim();
                            }
                        }
                        String accept = secKey == null ? "" : computeWebSocketAccept(secKey);
                        String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                                + "Upgrade: websocket\r\n"
                                + "Connection: Upgrade\r\n"
                                + "Sec-WebSocket-Accept: " + accept + "\r\n"
                                + "X-QWP-Managed-Format: mc/1\r\n"
                                + "X-QWP-Managed-Binding: " + binding.base64UrlBinding() + "\r\n"
                                + "X-Proxy-X-QWP-Durable-Ack: local\r\n"
                                + "X-QWP-Durable-Ack: enabled\r\n\r\n";
                        s.getOutputStream().write(resp.getBytes(StandardCharsets.US_ASCII));
                        s.getOutputStream().flush();
                    } catch (Exception ignored) {
                    }
                }
            }, "mock-qwp-prefixed-durable-ack");
            responder.setDaemon(true);
            responder.start();

            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                ws.setQwpDurableAckTiers(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE);
                ws.setQwpManagedBinding(binding);
                ws.connect("127.0.0.1", serverSocket.getLocalPort());
                ws.upgrade("/write/v4", null);
                Assert.assertTrue("strict managed X-QWP-Durable-Ack: enabled must sync isServerDurableAckEnabled()",
                        ws.isServerDurableAckEnabled());
                Assert.assertEquals("enabled", ws.getServerDurableAckEcho());
            } finally {
                responder.join(2_000L);
            }
        }
    }

    private static void assertManaged101CustomResponseRejected(
            DefaultHttpClientConfiguration cfg,
            ManagedBinding binding,
            String ownedBy,
            final String extraHeaders,
            String expectedCode,
            String expectedField,
            boolean expectedRetriable
    ) throws Exception {
        try (final ServerSocket serverSocket = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            Thread responder = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(5_000);
                        BufferedInputStream in = new BufferedInputStream(s.getInputStream());
                        ByteArrayOutputStream reqBuf = new ByteArrayOutputStream();
                        int state = 0;
                        while (state < 4) {
                            int b = in.read();
                            if (b < 0) {
                                break;
                            }
                            reqBuf.write(b);
                            if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                                    || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                                state++;
                            } else {
                                state = (b == '\r') ? 1 : 0;
                            }
                        }
                        String reqText = new String(reqBuf.toByteArray(), StandardCharsets.US_ASCII);
                        String secKey = null;
                        for (String line : reqText.split("\r\n")) {
                            if (line.regionMatches(true, 0, "Sec-WebSocket-Key:", 0, 18)) {
                                secKey = line.substring(18).trim();
                            }
                        }
                        String accept = secKey == null ? "" : computeWebSocketAccept(secKey);
                        String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                                + "Upgrade: websocket\r\n"
                                + "Connection: Upgrade\r\n"
                                + "Sec-WebSocket-Accept: " + accept + "\r\n"
                                + extraHeaders + "\r\n";
                        s.getOutputStream().write(resp.getBytes(StandardCharsets.US_ASCII));
                        s.getOutputStream().flush();
                    } catch (Exception ignored) {
                    }
                }
            }, "mock-qwp-custom-101");
            responder.setDaemon(true);
            responder.start();

            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                ws.setQwpDurableAckTiers(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE);
                ws.setQwpManagedBinding(binding);
                if (ownedBy != null) {
                    ws.setQwpOwnedBy(ownedBy);
                }
                ws.connect("127.0.0.1", serverSocket.getLocalPort());
                try {
                    ws.upgrade("/write/v4", null);
                    Assert.fail("expected QwpManagedHandshakeRefusedException");
                } catch (QwpManagedHandshakeRefusedException e) {
                    Assert.assertEquals(101, e.getStatusCode());
                    Assert.assertEquals(expectedCode, e.getErrorCode());
                    Assert.assertEquals(expectedField, e.getMismatchField());
                    Assert.assertEquals(expectedRetriable, e.isRetriable());
                }
            } finally {
                responder.join(2_000L);
            }
        }
    }

    private static void assertManagedUpgradeAuthFallsThrough(
            DefaultHttpClientConfiguration cfg,
            ManagedBinding binding,
            final int status,
            final String phrase
    ) throws Exception {
        try (final ServerSocket serverSocket = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"))) {
            Thread responder = new Thread(new Runnable() {
                @Override
                public void run() {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(5_000);
                        InputStream in = s.getInputStream();
                        int state = 0;
                        while (state < 4) {
                            int b = in.read();
                            if (b < 0) {
                                break;
                            }
                            if ((state == 0 && b == '\r') || (state == 1 && b == '\n')
                                    || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                                state++;
                            } else {
                                state = (b == '\r') ? 1 : 0;
                            }
                        }
                        String resp = "HTTP/1.1 " + status + " " + phrase + "\r\n"
                                + "Connection: close\r\n"
                                + "Content-Length: 0\r\n\r\n";
                        s.getOutputStream().write(resp.getBytes(StandardCharsets.US_ASCII));
                        s.getOutputStream().flush();
                    } catch (IOException ignored) {
                    }
                }
            }, "mock-qwp-auth-fallthrough");
            responder.setDaemon(true);
            responder.start();

            try (WebSocketClient ws = WebSocketClientFactory.newPlainTextInstance(cfg)) {
                ws.setQwpDurableAckTiers(DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE);
                ws.setQwpManagedBinding(binding);
                ws.connect("127.0.0.1", serverSocket.getLocalPort());
                try {
                    ws.upgrade("/write/v4", null);
                    Assert.fail("expected WebSocketUpgradeException for HTTP " + status);
                } catch (WebSocketUpgradeException e) {
                    Assert.assertEquals(status, e.getStatusCode());
                }
            } finally {
                responder.join(2_000L);
            }
        }
    }

    private static String computeWebSocketAccept(String secKey) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        sha1.update((secKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
        return Base64.getEncoder().encodeToString(sha1.digest());
    }

    private static String wireErrorReplyJson(String requestId, String code) {
        Map<String, Object> err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("operation_id", null);
        err.put("retry_after_ms", null);
        Map<String, Object> env = new LinkedHashMap<String, Object>();
        env.put("error", err);
        env.put("format", "mc/1");
        env.put("request_id", requestId);
        return StrictMc1Json.encodeCanonical(env);
    }

    private static void assertUpgradeStatusOutcome(
            final int status,
            final String errorCode,
            ManagedDiscoveryClient.LookupResult.Outcome expectedOutcome,
            String expectedErrorCode
    ) throws Exception {
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                String body = "";
                if (errorCode != null) {
                    Map<String, Object> err = new LinkedHashMap<String, Object>();
                    err.put("code", errorCode);
                    err.put("operation_id", null);
                    err.put("retry_after_ms", null);
                    Map<String, Object> env = new LinkedHashMap<String, Object>();
                    env.put("error", err);
                    env.put("format", "mc/1");
                    env.put("request_id", null);
                    body = StrictMc1Json.encodeCanonical(env);
                }
                StringBuilder resp = new StringBuilder();
                resp.append("HTTP/1.1 ").append(status).append(" Refused\r\n");
                if (status == 302) {
                    resp.append("Location: wss://evil.example:9443/v1/discovery\r\n");
                }
                resp.append("Content-Length: ").append(body.length()).append("\r\n\r\n");
                resp.append(body);
                out.write(resp.toString().getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult result = client.lookupFresh(5_000L);
                Assert.assertEquals(expectedOutcome, result.outcome());
                if (expectedOutcome == ManagedDiscoveryClient.LookupResult.Outcome.UNAVAILABLE) {
                    Assert.assertEquals(expectedErrorCode, result.reason());
                } else {
                    Assert.assertEquals(expectedErrorCode, result.errorCode());
                }
            }
        }
    }

    private static ManagedBinding bindingFor(String nodeId, long grantOrder, long endpointRevision, int qwpPort) {
        return new ManagedBinding(
                SCOPE,
                DATABASE_ID,
                new ManagedIntentRef(INTENT_OP_ID, INTENT_DIGEST),
                1L,
                new ManagedGrantRef(GRANT_OP_ID, grantOrder, new ManagedIncarnation(nodeId, 1L)),
                endpointRevision,
                "wss://127.0.0.1:" + qwpPort,
                "localhost"
        );
    }

    private static SSLContext buildSslContext(File keyStoreFile, File trustStoreFile) throws Exception {
        KeyManagerFactory kmf = null;
        if (keyStoreFile != null) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (FileInputStream fis = new FileInputStream(keyStoreFile)) {
                ks.load(fis, PASS);
            }
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASS);
        }
        KeyStore ts = KeyStore.getInstance("PKCS12");
        try (FileInputStream fis = new FileInputStream(trustStoreFile)) {
            ts.load(fis, PASS);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);

        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(kmf == null ? null : kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static ManagedCursor cursor(long raftTerm, long raftIndex) {
        return new ManagedCursor(AUTHORITY_ID, DATABASE_ID, raftTerm, 1L, raftIndex);
    }

    private static byte[] encodeServerFrame(boolean fin, int opcode, byte[] payload) {
        int len = payload.length;
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream(len + 10);
        outBuf.write((fin ? 0x80 : 0x00) | (opcode & 0x0F));
        if (len <= 125) {
            outBuf.write(len);
        } else if (len <= 65_535) {
            outBuf.write(126);
            outBuf.write((len >> 8) & 0xFF);
            outBuf.write(len & 0xFF);
        } else {
            outBuf.write(127);
            for (int shift = 56; shift >= 0; shift -= 8) {
                outBuf.write((int) ((((long) len) >> shift) & 0xFF));
            }
        }
        outBuf.write(payload, 0, len);
        return outBuf.toByteArray();
    }

    private static String eventFrameJson(String streamId, ManagedCursor prev, ManagedCursor cur, Map<String, Object> projection) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("cursor", cur.toJsonMap());
        m.put("kind", "event");
        m.put("payload", projection);
        m.put("previous_cursor", prev.toJsonMap());
        m.put("stream_id", streamId);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static String locateKeytool() {
        String javaHome = System.getProperty("java.home");
        File direct = new File(javaHome, "bin/keytool");
        if (direct.isFile()) {
            return direct.getAbsolutePath();
        }
        File parent = new File(new File(javaHome).getParentFile(), "bin/keytool");
        if (parent.isFile()) {
            return parent.getAbsolutePath();
        }
        return "keytool";
    }

    private static String lookupReplyJson(String requestId, String outcome, ManagedCursor cursor, ManagedBinding binding, String reason) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("binding", binding == null ? null : binding.toJsonMap());
        m.put("cursor", cursor == null ? null : cursor.toJsonMap());
        m.put("format", "mc/1");
        m.put("outcome", outcome);
        m.put("reason", reason);
        m.put("request_id", requestId);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static Map<String, Object> noActiveProjectionMap(String reason) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("outcome", "no_active");
        m.put("reason", reason);
        return m;
    }

    private static String resnapshotFrameJson(String reason) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("kind", "resnapshot_required");
        m.put("reason", reason);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static void runKeytool(String... args) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(args);
        pb.redirectErrorStream(true);
        Process p = pb.start();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        int n;
        InputStream is = p.getInputStream();
        while ((n = is.read(buf)) >= 0) {
            out.write(buf, 0, n);
        }
        int code = p.waitFor();
        if (code != 0) {
            throw new IllegalStateException("keytool failed (" + code + "): " + new String(out.toByteArray(), StandardCharsets.UTF_8));
        }
    }

    private static CoordinatorDiscoveryConfig singleEndpointConfig(int port, String expectedSan, long staleThresholdMs) {
        return CoordinatorDiscoveryConfig.builder(SCOPE, clientMtlsContext)
                .expectedDatabaseId(DATABASE_ID)
                .addEndpoint("wss://127.0.0.1:" + port + "/v1/discovery", expectedSan)
                .clientIdentity("ingest-client-1")
                .staleThresholdMillis(staleThresholdMs)
                .maxHttpHeaderBytes(16_384)
                .maxFrameBytes(65_536)
                .build();
    }

    private static String snapshotFrameJson(String requestId, ManagedCursor cursor, Map<String, Object> projection) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("cursor", cursor.toJsonMap());
        m.put("format", "mc/1");
        m.put("kind", "snapshot");
        m.put("projection", projection);
        m.put("request_id", requestId);
        return StrictMc1Json.encodeCanonical(m);
    }

    private interface ServerHandler {
        void handle(ServerSession session) throws IOException;
    }

    private static class MockDiscoveryServer implements Closeable {
        private final Thread acceptThread;
        private final ServerHandler handler;
        private final ExecutorService workers = Executors.newCachedThreadPool();
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final SSLServerSocket serverSocket;

        private MockDiscoveryServer(SSLContext sslContext, boolean requireClientAuth, ServerHandler handler) throws IOException {
            this.handler = handler;
            this.serverSocket = (SSLServerSocket) sslContext.getServerSocketFactory().createServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
            this.serverSocket.setNeedClientAuth(requireClientAuth);
            this.acceptThread = new Thread(new Runnable() {
                @Override
                public void run() {
                    while (!closed.get()) {
                        try {
                            final SSLSocket sock = (SSLSocket) serverSocket.accept();
                            workers.submit(new Runnable() {
                                @Override
                                public void run() {
                                    serveClient(sock);
                                }
                            });
                        } catch (IOException e) {
                            if (!closed.get()) {
                                // ignore transient accept errors on shutdown
                            }
                        }
                    }
                }
            }, "mock-coord-discovery-accept");
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        }

        @Override
        public void close() throws IOException {
            closed.set(true);
            serverSocket.close();
            workers.shutdownNow();
            try {
                acceptThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private int port() {
            return serverSocket.getLocalPort();
        }

        protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
            String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n"
                    + "X-QuestDB-Authority: " + AUTHORITY_ID + "\r\n\r\n";
            out.write(resp.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        protected void beforeHandshake(SSLSocket sock) throws IOException {
        }

        private void serveClient(SSLSocket sock) {
            try {
                sock.setSoTimeout(5_000);
                beforeHandshake(sock);
                sock.startHandshake();
                String peerDn = null;
                try {
                    Certificate[] certs = sock.getSession().getPeerCertificates();
                    if (certs != null && certs.length > 0 && certs[0] instanceof X509Certificate) {
                        peerDn = ((X509Certificate) certs[0]).getSubjectX500Principal().getName();
                    }
                } catch (Exception ignored) {
                    // client cert not required on untrusted test
                }
                BufferedInputStream in = new BufferedInputStream(sock.getInputStream());
                OutputStream out = sock.getOutputStream();
                Map<String, String> headers = readUpgradeHeaders(in);
                String secKey = headers.get("sec-websocket-key");
                String accept = secKey == null ? "" : computeAccept(secKey);
                writeRawUpgradeResponse(out, accept);
                if (handler != null) {
                    handler.handle(new ServerSession(sock, in, out, headers, peerDn));
                }
            } catch (Exception ignored) {
                // client closed or handshake rejected
            } finally {
                try {
                    sock.close();
                } catch (IOException ignored) {
                }
            }
        }

        private static String computeAccept(String key) {
            try {
                MessageDigest md = MessageDigest.getInstance("SHA-1");
                md.update(key.getBytes(StandardCharsets.US_ASCII));
                md.update(WS_GUID.getBytes(StandardCharsets.US_ASCII));
                return Base64.getEncoder().encodeToString(md.digest());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        private static Map<String, String> readUpgradeHeaders(InputStream in) throws IOException {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            int state = 0;
            while (true) {
                int b = in.read();
                if (b < 0) {
                    throw new IOException("EOF");
                }
                buf.write(b);
                if ((state == 0 && b == '\r') || (state == 1 && b == '\n') || (state == 2 && b == '\r') || (state == 3 && b == '\n')) {
                    state++;
                    if (state == 4) {
                        break;
                    }
                } else {
                    state = (b == '\r') ? 1 : 0;
                }
            }
            String raw = new String(buf.toByteArray(), StandardCharsets.US_ASCII);
            String[] lines = raw.split("\r\n");
            Map<String, String> map = new LinkedHashMap<String, String>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon > 0) {
                    map.put(lines[i].substring(0, colon).trim().toLowerCase(), lines[i].substring(colon + 1).trim());
                }
            }
            return map;
        }
    }

    private static final class ServerSession {
        private final Map<String, String> headers;
        private final InputStream in;
        private final OutputStream out;
        private final String peerClientDn;
        private final SSLSocket socket;

        private ServerSession(SSLSocket socket, InputStream in, OutputStream out, Map<String, String> headers, String peerClientDn) {
            this.socket = socket;
            this.in = in;
            this.out = out;
            this.headers = headers;
            this.peerClientDn = peerClientDn;
        }

        private String readClientTextFrame() throws IOException {
            byte[] payload = readClientFrame(0x1);
            return new String(payload, StandardCharsets.UTF_8);
        }

        private boolean tryReadClientPong(int timeoutMs) {
            try {
                socket.setSoTimeout(timeoutMs);
                readClientFrame(0xA);
                return true;
            } catch (IOException e) {
                return false;
            }
        }

        private byte[] readClientFrame(int expectedOpcode) throws IOException {
            int b0 = in.read();
            int b1 = in.read();
            if (b0 < 0 || b1 < 0) {
                throw new IOException("EOF reading client frame");
            }
            int opcode = b0 & 0x0F;
            boolean masked = (b1 & 0x80) != 0;
            int len = b1 & 0x7F;
            if (len == 126) {
                len = ((in.read() & 0xFF) << 8) | (in.read() & 0xFF);
            } else if (len == 127) {
                long l = 0L;
                for (int i = 0; i < 8; i++) {
                    l = (l << 8) | (in.read() & 0xFFL);
                }
                len = (int) l;
            }
            byte[] mask = new byte[4];
            if (masked) {
                readFully(mask);
            }
            byte[] payload = new byte[len];
            readFully(payload);
            if (masked) {
                for (int i = 0; i < len; i++) {
                    payload[i] ^= mask[i & 3];
                }
            }
            if (opcode != expectedOpcode) {
                throw new IOException("expected opcode " + expectedOpcode + ", got " + opcode);
            }
            return payload;
        }

        private void readFully(byte[] dst) throws IOException {
            int off = 0;
            while (off < dst.length) {
                int n = in.read(dst, off, dst.length - off);
                if (n < 0) {
                    throw new IOException("EOF");
                }
                off += n;
            }
        }

        private synchronized void sendFrame(int opcode, byte[] payload) throws IOException {
            out.write(encodeServerFrame(true, opcode, payload));
            out.flush();
        }

        private synchronized void sendRaw(byte[] data) throws IOException {
            sendRaw(data, 0, data.length);
        }

        private synchronized void sendRaw(byte[] data, int off, int len) throws IOException {
            out.write(data, off, len);
            out.flush();
        }

        private void sendPing(byte[] payload) throws IOException {
            sendFrame(0x9, payload);
        }

        private void sendText(String text) throws IOException {
            sendFrame(0x1, text.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static final class WatchClientConn {
        private final CountDownLatch done = new CountDownLatch(1);
        private final ServerSession session;

        private WatchClientConn(ServerSession session) {
            this.session = session;
        }

        private void awaitClose() {
            try {
                done.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void release() {
            done.countDown();
        }

        private void sendQuietly(String json) {
            try {
                session.sendText(json);
            } catch (IOException ignored) {
            }
        }
    }
}
