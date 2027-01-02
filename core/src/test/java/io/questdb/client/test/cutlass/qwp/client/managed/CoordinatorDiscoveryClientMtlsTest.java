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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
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
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.LeafCertificateIdentity;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedConnectFencer;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.managed.SharedDiscoveryHub;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.TestPorts.ClosedPort;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NoRouteToHostException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.ProviderException;
import java.security.SecureRandom;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Real mutual-TLS RFC 6455 WebSocket integration tests for {@link CoordinatorDiscoveryClient}
 * speaking the normative {@code mc/1} {@code WSS /v1/discovery} protocol.
 */
public class CoordinatorDiscoveryClientMtlsTest {

    private static final String AUTHORITY_ID = "01960000-0000-7000-8000-000000000001";
    private static final String DATABASE_ID = "01960000-0000-7000-8000-000000000002";
    private static final String FAILED = "managed discovery failed: ";
    private static final String GRANT_OP_ID = "op-grant-1";
    private static final byte[] HANDSHAKE_FAILURE_ALERT = {0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28};
    private static final String INTENT_DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String INTENT_OP_ID = "op-intent-1";
    private static final String NODE_A = "01960000-0000-7000-8000-00000000000a";
    private static final String NODE_B = "01960000-0000-7000-8000-00000000000b";
    private static final String NO_FALLBACK = "; refusing cached fallback";
    private static final String NO_PRIMARY = "managed discovery failed: no listed coordinator can name the primary"
            + " (is the cluster initialized with a policy, its quorum up and its leader listed?): ";
    private static final char[] PASS = "changeit".toCharArray();
    private static final Pattern REQUEST_ID = Pattern.compile("\"request_id\":\"([0-9a-f-]{36})\"");
    private static final ManagedScope SCOPE = new ManagedScope(AUTHORITY_ID, "prod", "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private static SSLContext clientMtlsContext;
    private static SSLContext clientNoKeyContext;
    private static File pkiDir;
    private static SSLContext serverMtlsContext;
    private static SSLContext untrustedServerContext;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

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
    public void testAnswersPingsWhileItWaitsForTheLookupReply() throws Exception {
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final AtomicReference<String> pong = new AtomicReference<>();
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, session -> {
            String requestId = requestIdOf(session.readClientTextFrame());
            session.sendFrame(0xA, new byte[0]);
            session.sendPing("are you there".getBytes(StandardCharsets.US_ASCII));
            pong.set(new String(session.readClientFrame(0xA), StandardCharsets.US_ASCII));
            session.sendText(lookupReplyJson(requestId, "active", cursor(1L, 5L), binding, "none"));
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()))) {
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
            Assert.assertTrue("got " + res, res.isActive());
            Assert.assertEquals("are you there", pong.get());
        }
    }

    @Test
    public void testBusyCoordinatorIsAskedAgain() throws Exception {
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final String active = lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none");
        final String[] busyAnswers = {
                httpStatus(429),
                httpError(429, "capacity_exhausted"),
                httpError(429, "rate_limited"),
                httpStatus(503),
                httpError(503, "authority_unavailable"),
                httpError(503, "capacity_exhausted"),
                unavailableReply("authority_unavailable"),
                unavailableReply("capacity_exhausted"),
                unavailableReply("rate_limited"),
                wireErrorReplyJson("$ID", "authority_unavailable"),
                wireErrorReplyJson("$ID", "capacity_exhausted"),
                wireErrorReplyJson("$ID", "rate_limited"),
        };
        for (String busy : busyAnswers) {
            try (ScriptedCoordinator coordinator = new ScriptedCoordinator(serverMtlsContext, busy, busy, active);
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(coordinator.address()))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue(busy + ", got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                Assert.assertEquals(busy, 3, coordinator.asks.get());
            }
        }

        // Any other answer to the next attempt ends the lookup too, and is the one it reports.
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final QwpManagedDiscoveryUnavailableException.Reason refused = QwpManagedDiscoveryUnavailableException.Reason.REFUSED;
        final Object[][] others = {
                // answer, reason, code, text, error
                {lookupReplyJson("$ID", "no_active", cursor(1L, 5L), null, "boot_pending"),
                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "boot_pending",
                        "no active primary published (boot_pending)"},
                {httpStatus(403), refused, "not_authorized",
                        "managed discovery refused (not_authorized): coordinator {} answered: HTTP upgrade refused with status 403",
                        "UpgradeRefusedException"},
                {httpError(503, "persistence_uncertain"), failed, "persistence_uncertain",
                        FAILED + "coordinator {} answered: HTTP upgrade refused with status 503 (persistence_uncertain)" + NO_FALLBACK,
                        "UpgradeRefusedException"},
                {httpStatus(500), failed, "authority_unavailable",
                        FAILED + "coordinator {} answered: HTTP upgrade refused with status 500" + NO_FALLBACK, "UpgradeRefusedException"},
                {unavailableReply("request_timeout"), failed, "request_timeout",
                        FAILED + "coordinator {} replied request_timeout" + NO_FALLBACK},
        };
        for (Object[] row : others) {
            ScriptedCoordinator coordinator = new ScriptedCoordinator(serverMtlsContext, httpStatus(429), (String) row[0]);
            assertLookupFails(coordinator, (QwpManagedDiscoveryUnavailableException.Reason) row[1], (String) row[2], (String) row[3],
                    Arrays.copyOfRange(row, 4, row.length, String[].class));
            Assert.assertEquals((String) row[0], 2, coordinator.asks.get());
        }
    }

    @Test
    public void testBusyCoordinatorKeepsItsAnswerWhenTimeRunsOut() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final String refusal = httpError(429, "capacity_exhausted");
        final String answered = " answered: HTTP upgrade refused with status 429 (capacity_exhausted)";
        final ManualClock clock = new ManualClock();

        // The next attempt gets no answer, to the upgrade and to the request.
        final CountDownLatch release = new CountDownLatch(1);
        for (boolean isUpgraded : new boolean[]{false, true}) {
            ScriptedCoordinator silent = new ScriptedCoordinator(serverMtlsContext, refusal, isUpgraded ? unavailableReply("shutdown") : httpStatus(503)) {
                @Override
                protected void beforeAnswer(int ask, boolean isUpgraded) {
                    if (ask == 2) {
                        clock.advance(1, TimeUnit.HOURS);
                        awaitQuietly(release);
                    }
                }
            };
            assertLookupFails(silent, clock, failed, "capacity_exhausted", FAILED + "coordinator {}" + answered + NO_FALLBACK, "UpgradeRefusedException");
            Assert.assertEquals(2, silent.asks.get());
        }
        release.countDown();

        // The first of two busy coordinators uses up the time. Each coordinator appears once, in the listed order.
        try (ScriptedCoordinator first = stayingBusy(serverMtlsContext, clock, unavailableReply("rate_limited"));
             ClosedPort down = new ClosedPort();
             ScriptedCoordinator second = stayingBusy(serverMtlsContext, clock, refusal);
             ScriptedCoordinator follower = new ScriptedCoordinator(serverMtlsContext, unavailableReply("authority_unavailable"))) {
            assertLookupFails(configOf(follower.address(), first.address(), down.address(), second.address()), clock, failed, "rate_limited",
                    FAILED + "coordinator " + first.address() + " replied rate_limited; coordinator " + down.address()
                            + " could not be reached: <jdk>; coordinator " + second.address() + answered
                            + "; coordinator " + follower.address() + " replied authority_unavailable" + NO_FALLBACK,
                    "ConnectFailedException <- ConnectException", "UpgradeRefusedException");
            Assert.assertEquals(2, first.asks.get());
            Assert.assertEquals(1, second.asks.get());
            Assert.assertEquals(1, follower.asks.get());
        }

        // On the real clock. The pauses take at least 25, 50, 100 and 200 ms, and then 250 ms each.
        try (ScriptedCoordinator busy = new ScriptedCoordinator(serverMtlsContext, refusal);
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(busy.address()))) {
            assertUnavailable(client.lookupFresh(2_000L), failed, "capacity_exhausted",
                    FAILED + "coordinator " + busy.address() + answered + NO_FALLBACK, "UpgradeRefusedException");
            int asks = busy.asks.get();
            Assert.assertTrue("asked " + asks + " times", asks >= 3 && asks <= 11);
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
    public void testConcurrentConnectionsNeverMixCertificatesDuringRotation() throws Exception {
        final RotationPki pki = new RotationPki();
        final Path dir = tmp.newFolder("concurrent-rotation").toPath();
        pki.write(dir, pki.first);
        final int threads = 4;
        final RecordingHandler handler = new RecordingHandler();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, handler);
             final CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()))) {
            final AtomicBoolean isRotating = new AtomicBoolean(true);
            List<Future<Void>> lookups = new ArrayList<Future<Void>>();
            // The server closes each watch after its snapshot, so the watch thread keeps reconnecting too.
            try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, new RecordingWatchListener())) {
                for (int t = 0; t < threads; t++) {
                    lookups.add(pool.submit(new Callable<Void>() {
                        @Override
                        public Void call() {
                            do {
                                // A half-written or mismatched set must never fail a lookup.
                                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(20_000L);
                                Assert.assertTrue("got " + res, res.isActive());
                            } while (isRotating.get());
                            return null;
                        }
                    }));
                }
                for (int i = 0; i < 40; i++) {
                    pki.write(dir, i % 2 == 0 ? pki.otherIdentity : pki.first);
                    Assert.assertTrue(client.lookupFresh(20_000L).isActive());
                }
                isRotating.set(false);
                for (int i = 0; i < lookups.size(); i++) {
                    lookups.get(i).get(30, TimeUnit.SECONDS);
                }
            }
            List<String> presented = new ArrayList<String>(handler.presented);
            Assert.assertTrue(presented.contains("CN=cert-1 sender.test"));
            Assert.assertTrue(presented.contains("CN=cert-3 Other.test"));
            presented.removeAll(Arrays.asList("CN=cert-1 sender.test", "CN=cert-3 Other.test"));
            Assert.assertEquals("a connection mixed two certificates", new ArrayList<String>(), presented);

            pki.write(dir, pki.second);
            Assert.assertTrue(client.lookupFresh(5_000L).isActive());
            Assert.assertTrue(handler.presented.contains("CN=cert-2 sender.test"));
        } finally {
            pool.shutdownNow();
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        bothAttached.countDown();
                        if (snapshot.primary().kind() == PrimaryProjection.Kind.ACTIVE
                                && NODE_B.equals(snapshot.primary().binding().grant().owner().nodeId())) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        bothAttached.countDown();
                        if (snapshot.primary().kind() == PrimaryProjection.Kind.ACTIVE
                                && NODE_B.equals(snapshot.primary().binding().grant().owner().nodeId())) {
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
                                        if (r.isActive()) {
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
                        Assert.assertTrue(latest.isActive());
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
    public void testConnectionInFlightKeepsItsCertificateAndIdentityTogether() throws Exception {
        final RotationPki pki = new RotationPki();
        final Path dir = tmp.newFolder("in-flight").toPath();
        pki.write(dir, pki.first);
        final CountDownLatch firstAccepted = new CountDownLatch(1);
        final CountDownLatch releaseFirst = new CountDownLatch(1);
        final AtomicInteger accepted = new AtomicInteger();
        final RecordingHandler handler = new RecordingHandler();
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, handler) {
            @Override
            protected void beforeHandshake(SSLSocket sock) {
                if (accepted.getAndIncrement() == 0) {
                    firstAccepted.countDown();
                    try {
                        releaseFirst.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                }
            }
        }; final CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()))) {
            Future<ManagedDiscoveryClient.LookupResult> inFlight = exec.submit(new Callable<ManagedDiscoveryClient.LookupResult>() {
                @Override
                public ManagedDiscoveryClient.LookupResult call() {
                    return client.lookupFresh(20_000L);
                }
            });
            Assert.assertTrue(firstAccepted.await(5, TimeUnit.SECONDS));

            pki.write(dir, pki.otherIdentity);
            Assert.assertTrue(client.lookupFresh(5_000L).isActive());

            releaseFirst.countDown();
            ManagedDiscoveryClient.LookupResult first = inFlight.get(20, TimeUnit.SECONDS);
            Assert.assertTrue("got " + first, first.isActive());
            Assert.assertEquals(Arrays.asList("CN=cert-3 Other.test", "CN=cert-1 sender.test"), handler.presented);
        } finally {
            releaseFirst.countDown();
            exec.shutdownNow();
        }
    }

    @Test
    public void testDecodesMessagesAsTheCoordinatorSendsThem() throws Exception {
        // Matches T1-C5 TopologyLookupRequestPayload / TopologyWatchSubscribePayload /
        // TopologyDiscoveryLookupReply / TopologyWatchSnapshotFrame / WatchFrame<DiscoveryTopology>.
        final String requestId = "55555555-5555-4555-8555-555555555555";
        final String active = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"outcome\":\"ok\","
                + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"20\"},"
                + "\"projection\":{\"primary\":{\"outcome\":\"active\","
                + "\"binding\":{\"scope\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"cluster\":\"review-only\",\"storage_namespace\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"},"
                + "\"database_id\":\"44444444-4444-4444-8444-444444444444\","
                + "\"active_intent\":{\"operation_id\":\"initialize-1\",\"intent_digest\":\"ca78ca3562ad8fc91572a6fe6a7b1718591edf8293d8e0b39a682f80a32db06d\"},"
                + "\"epoch\":\"1\",\"grant\":{\"operation_id\":\"initialize-1\",\"order\":\"1\",\"owner\":{\"node_id\":\"22222222-2222-4222-8222-222222222222\",\"generation\":\"1\"}},"
                + "\"endpoint_revision\":\"2\",\"qwp_origin\":\"https://node-a.example:9000\",\"tls_identity\":\"node-a.example\"}},"
                + "\"servers\":[{\"endpoint_revision\":\"2\",\"generation\":\"1\",\"node_id\":\"22222222-2222-4222-8222-222222222222\","
                + "\"qwp_origin\":\"https://node-a.example:9000\",\"read_ready\":true,\"role\":\"primary\",\"tls_identity\":\"node-a.example\",\"zone\":null}]},"
                + "\"reason\":\"none\"}";
        final String noActive = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"outcome\":\"ok\","
                + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"20\"},"
                + "\"projection\":{\"primary\":{\"outcome\":\"no_active\",\"reason\":\"boot_pending\"},\"servers\":[]},\"reason\":\"none\"}";
        final String unavailable = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"outcome\":\"unavailable\",\"cursor\":null,\"projection\":null,\"reason\":\"authority_unavailable\"}";
        final String refused = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"outcome\":\"refused\",\"cursor\":null,\"projection\":null,\"reason\":\"binding_unverified\"}";
        final String error = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"error\":{\"code\":\"authority_unavailable\",\"operation_id\":null,\"retry_after_ms\":1000}}";

        final AtomicReference<String> reply = new AtomicReference<String>();
        final AtomicReference<String> request = new AtomicReference<String>();
        ManagedScope scope = new ManagedScope(
                "11111111-1111-4111-8111-111111111111",
                "review-only",
                "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        try (MockDiscoveryServer server = new CoordinatorUpgradeServer("", new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String text = session.readClientTextFrame();
                String clientRequestId = requestIdOf(text);
                request.set(text.replace(clientRequestId, requestId));
                session.sendText(reply.get().replace(requestId, clientRequestId));
            }
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                CoordinatorDiscoveryConfig.builder(scope, clientMtlsContext)
                        .expectedDatabaseId("44444444-4444-4444-8444-444444444444")
                        .addEndpoint("wss://127.0.0.1:" + server.port() + "/v1/discovery", "coord-1.internal")
                        .build())) {
            reply.set(active);
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
            Assert.assertTrue("got " + res, res.isActive());
            // T1-C5 TopologyLookupRequestPayload with sorted keys.
            Assert.assertEquals(
                    "{\"format\":\"mc/1\",\"payload\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\","
                            + "\"cluster\":\"review-only\","
                            + "\"database_id\":\"44444444-4444-4444-8444-444444444444\","
                            + "\"storage_namespace\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"},"
                            + "\"request_id\":\"55555555-5555-4555-8555-555555555555\"}",
                    request.get()
            );
            assertFixtureCursor(res.cursor(), 20L);
            ManagedBinding binding = res.binding();
            Assert.assertEquals(scope, binding.scope());
            Assert.assertEquals("44444444-4444-4444-8444-444444444444", binding.databaseId());
            Assert.assertEquals(
                    new ManagedIntentRef("initialize-1", "ca78ca3562ad8fc91572a6fe6a7b1718591edf8293d8e0b39a682f80a32db06d"),
                    binding.activeIntent()
            );
            Assert.assertEquals(1L, binding.epoch());
            Assert.assertEquals(
                    new ManagedGrantRef("initialize-1", 1L, new ManagedIncarnation("22222222-2222-4222-8222-222222222222", 1L)),
                    binding.grant()
            );
            Assert.assertEquals(2L, binding.endpointRevision());
            Assert.assertEquals("https://node-a.example:9000", binding.qwpOrigin());
            Assert.assertEquals("node-a.example", binding.parsedHost());
            Assert.assertEquals(9000, binding.parsedPort());
            Assert.assertEquals("node-a.example", binding.tlsIdentity());

            reply.set(noActive);
            res = client.lookupFresh(5_000L);
            Assert.assertTrue("got " + res, res.isNoActive());
            Assert.assertEquals("boot_pending", res.reason());
            assertFixtureCursor(res.cursor(), 20L);

            String[] quorumLoss = {unavailable, error};
            for (int i = 0; i < quorumLoss.length; i++) {
                reply.set(quorumLoss[i]);
                res = client.lookupFresh(5_000L);
                Assert.assertTrue("got " + res, res.isUnavailable());
                Assert.assertEquals("authority_unavailable", res.reason());
                Assert.assertTrue(res.isQuorumUnavailable());
            }

            reply.set(refused);
            res = client.lookupFresh(5_000L);
            Assert.assertTrue("got " + res, res.isRefused());
            Assert.assertEquals("not_authorized", res.errorCode());
            Assert.assertEquals("binding_unverified", res.reason());
        }

        // T1-C5 TopologyWatchSnapshotFrame + WatchFrame<DiscoveryTopology>.
        final String snapshot = "{\"format\":\"mc/1\",\"request_id\":\"55555555-5555-4555-8555-555555555555\",\"kind\":\"snapshot\","
                + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"19\"},"
                + "\"projection\":{\"primary\":{\"outcome\":\"no_active\",\"reason\":\"boot_pending\"},\"servers\":[]}}";
        final String[] stream = {
                // watch-active
                "{\"kind\":\"event\",\"stream_id\":\"66666666-6666-4666-8666-666666666666\","
                        + "\"previous_cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"19\"},"
                        + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"20\"},"
                        + "\"payload\":{\"primary\":{\"outcome\":\"active\",\"binding\":{\"scope\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"cluster\":\"review-only\",\"storage_namespace\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"},"
                        + "\"database_id\":\"44444444-4444-4444-8444-444444444444\","
                        + "\"active_intent\":{\"operation_id\":\"initialize-1\",\"intent_digest\":\"ca78ca3562ad8fc91572a6fe6a7b1718591edf8293d8e0b39a682f80a32db06d\"},"
                        + "\"epoch\":\"1\",\"grant\":{\"operation_id\":\"initialize-1\",\"order\":\"1\",\"owner\":{\"node_id\":\"22222222-2222-4222-8222-222222222222\",\"generation\":\"1\"}},"
                        + "\"endpoint_revision\":\"2\",\"qwp_origin\":\"wss://node-a.example:9000/write/v4\",\"tls_identity\":\"node-a.example\"}},"
                        + "\"servers\":[{\"endpoint_revision\":\"2\",\"generation\":\"1\",\"node_id\":\"22222222-2222-4222-8222-222222222222\","
                        + "\"qwp_origin\":\"wss://node-a.example:9000/write/v4\",\"read_ready\":true,\"role\":\"primary\",\"tls_identity\":\"node-a.example\",\"zone\":null}]}}",
                // watch-withdrawal
                "{\"kind\":\"event\",\"stream_id\":\"66666666-6666-4666-8666-666666666666\","
                        + "\"previous_cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"20\"},"
                        + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"22\"},"
                        + "\"payload\":{\"primary\":{\"outcome\":\"no_active\",\"reason\":\"stale_incarnation\"},\"servers\":[]}}",
                // watch-binding-refused
                "{\"kind\":\"event\",\"stream_id\":\"66666666-6666-4666-8666-666666666666\","
                        + "\"previous_cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"22\"},"
                        + "\"cursor\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\",\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"term\":\"1\",\"leader_id\":\"1\",\"index\":\"23\"},"
                        + "\"payload\":{\"primary\":{\"outcome\":\"binding_refused\",\"reason\":\"binding_unverified\"},\"servers\":[]}}",
                // WatchFrame::ResnapshotRequired in managed-types/src/control.rs
                "{\"kind\":\"resnapshot_required\",\"reason\":\"authority_unavailable\"}"
        };
        final AtomicInteger watchConnections = new AtomicInteger();
        request.set(null);
        try (MockDiscoveryServer server = new CoordinatorUpgradeServer("", new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                if (watchConnections.getAndIncrement() > 0) {
                    return;
                }
                String text = session.readClientTextFrame();
                String clientRequestId = requestIdOf(text);
                request.set(text.replace(clientRequestId, requestId));
                session.sendText(snapshot.replace(requestId, clientRequestId));
                for (int i = 0; i < stream.length; i++) {
                    session.sendText(stream[i]);
                }
            }
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                CoordinatorDiscoveryConfig.builder(scope, clientMtlsContext)
                        .expectedDatabaseId("44444444-4444-4444-8444-444444444444")
                        .addEndpoint("wss://127.0.0.1:" + server.port() + "/v1/discovery", "coord-1.internal")
                        .build())) {
            RecordingWatchListener listener = new RecordingWatchListener();
            try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
                String[] expected = {
                        "19 NO_ACTIVE boot_pending",
                        "20 ACTIVE wss://node-a.example:9000/write/v4",
                        "22 NO_ACTIVE stale_incarnation",
                        "23 BINDING_REFUSED binding_unverified",
                        "resnapshot authority_unavailable"
                };
                for (int i = 0; i < expected.length; i++) {
                    Assert.assertEquals(expected[i], listener.events.poll(10, TimeUnit.SECONDS));
                }
            }
            // T1-C5 TopologyWatchSubscribePayload: flat 5-key payload.
            Assert.assertEquals(
                    "{\"format\":\"mc/1\",\"payload\":{\"authority_id\":\"11111111-1111-4111-8111-111111111111\","
                            + "\"cluster\":\"review-only\","
                            + "\"database_id\":\"44444444-4444-4444-8444-444444444444\",\"resume_after\":null,"
                            + "\"storage_namespace\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"},"
                            + "\"request_id\":\"55555555-5555-4555-8555-555555555555\"}",
                    request.get()
            );
        }
    }

    @Test
    public void testClosedOrInterruptedLookupStopsWaitingForABusyCoordinator() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        long fastestCloseMs = Long.MAX_VALUE;
        for (int i = 0; i < 4; i++) {
            final boolean isClosed = i > 0;
            final AtomicBoolean isInterrupted = new AtomicBoolean();
            final AtomicReference<ManagedDiscoveryClient.LookupResult> result = new AtomicReference<>();
            try (ScriptedCoordinator busy = new ScriptedCoordinator(serverMtlsContext, httpStatus(429));
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(busy.address()))) {
                Thread lookup = new Thread(() -> {
                    result.set(client.lookupFresh(60_000L));
                    isInterrupted.set(Thread.currentThread().isInterrupted());
                }, "busy-lookup");
                lookup.setDaemon(true);
                lookup.start();
                // From here on a pause takes at least 200 ms.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (busy.asks.get() < 4 && System.nanoTime() < deadline) {
                    Thread.sleep(1L);
                }
                awaitPause(lookup);
                int asks = busy.asks.get();
                Assert.assertTrue("asked " + asks + " times", asks >= 4);

                long startNanos = System.nanoTime();
                if (isClosed) {
                    client.close();
                } else {
                    lookup.interrupt();
                }
                lookup.join(10_000L);
                if (isClosed) {
                    fastestCloseMs = Math.min(fastestCloseMs, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                }
                Assert.assertFalse(lookup.isAlive());
                String code = isClosed ? "client_closed" : "request_cancelled";
                assertUnavailable(result.get(), failed, code, "managed discovery unavailable (" + code + ')' + NO_FALLBACK);
                Assert.assertEquals("the caller must see the interrupt", !isClosed, isInterrupted.get());
                Assert.assertEquals("asked again", asks, busy.asks.get());
            }
        }
        Assert.assertTrue("close() must end the pause, took " + fastestCloseMs + " ms", fastestCloseMs < 150L);
    }

    @Test
    public void testClosedWhileDialingConnectsNowhere() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final AtomicInteger connections = new AtomicInteger();
        final AtomicInteger dialAttempts = new AtomicInteger();
        final AtomicReference<Runnable> onDial = new AtomicReference<>();
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void beforeHandshake(SSLSocket sock) {
                connections.incrementAndGet();
            }
        }) {
            CoordinatorDiscoveryClient.SocketConnector scriptedDial = (socket, endpoint, timeoutMs) -> {
                Assert.assertEquals(server.port(), endpoint.getPort());
                dialAttempts.incrementAndGet();
                onDial.get().run();
                socket.connect(endpoint, timeoutMs);
            };
            try (CoordinatorDiscoveryClient closing = new CoordinatorDiscoveryClient(
                    configOf(server.address()), System::nanoTime, InetAddress::getAllByName, scriptedDial)) {
                onDial.set(closing::close);
                assertUnavailable(closing.lookupFresh(60_000L), failed, "client_closed",
                        "managed discovery unavailable (client_closed)" + NO_FALLBACK);
                Assert.assertEquals(1, dialAttempts.get());
            }

            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    configOf(server.address()), System::nanoTime, InetAddress::getAllByName, scriptedDial)) {
                onDial.set(() -> client.abortInFlightLookup(Thread.currentThread()));
                assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable",
                        FAILED + "coordinator " + server.address() + " could not be reached: <jdk>" + NO_FALLBACK,
                        "ConnectFailedException <- SocketException");
                Assert.assertEquals(2, dialAttempts.get());

                CountDownLatch dialing = new CountDownLatch(1);
                onDial.set(() -> {
                    dialing.countDown();
                    // Until close() interrupts the watch.
                    awaitQuietly(new CountDownLatch(1));
                });
                ManagedDiscoveryClient.WatchHandle watch = client.watch(null, new RecordingWatchListener());
                try {
                    Assert.assertTrue(dialing.await(10, TimeUnit.SECONDS));
                } finally {
                    watch.close();
                }
                Assert.assertEquals(3, dialAttempts.get());
                Assert.assertEquals(0, connections.get());

                // An interrupt does not end the dial, but the lookup.
                onDial.set(() -> Thread.currentThread().interrupt());
                try {
                    assertUnavailable(client.lookupFresh(60_000L), failed, "request_cancelled",
                            "managed discovery unavailable (request_cancelled)" + NO_FALLBACK);
                    Assert.assertEquals(4, dialAttempts.get());
                } finally {
                    Assert.assertTrue(Thread.interrupted());
                }
            }
        }
    }

    @Test
    public void testDefinitiveAnswerEndsTheLookup() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final AtomicInteger untouchedConnections = new AtomicInteger();
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        try (ClosedPort down = new ClosedPort();
             ListeningPort first = new ListeningPort();
             ListeningPort second = new ListeningPort();
             MockDiscoveryServer follower = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             MockDiscoveryServer active = replying(serverMtlsContext, lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none"));
             MockDiscoveryServer noActive = replying(serverMtlsContext, lookupReplyJson("$ID", "no_active", cursor(1L, 5L), null, "boot_pending"));
             MockDiscoveryServer forbidding = answering(serverMtlsContext, httpError(403, "not_authorized"));
             MockDiscoveryServer redirecting = answering(serverMtlsContext, httpStatus(302));
             MockDiscoveryServer refusing = replying(serverMtlsContext, lookupReplyJson("$ID", "refused", null, null, "binding_unverified"));
             MockDiscoveryServer untouched = new MockDiscoveryServer(serverMtlsContext, true, null) {
                 @Override
                 protected void beforeHandshake(SSLSocket sock) {
                     untouchedConnections.incrementAndGet();
                 }
             }) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    configOf(down.address(), follower.address(), active.address(), untouched.address()))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                Assert.assertNull(res.failure());
                Assert.assertNull(res.failureCause());
            }
            assertLookupFails(
                    configOf(down.address(), follower.address(), noActive.address(), untouched.address()),
                    QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "boot_pending",
                    "no active primary published (boot_pending)");

            // When no other coordinator names the primary, a refusal is reported alone, wherever it is listed.
            String[][] refusals = {
                    // address, text, error
                    {forbidding.address(), " answered: HTTP upgrade refused with status 403 (not_authorized)", "UpgradeRefusedException"},
                    {redirecting.address(), " redirected: coordinator discovery endpoint attempted HTTP redirect (302)", "ManagedProtocolException"},
                    {refusing.address(), " replied binding_unverified", null},
            };
            for (String[] refusal : refusals) {
                String address = refusal[0];
                String[][] lists = {
                        {address, down.address(), follower.address()},
                        {down.address(), address, follower.address()},
                        {follower.address(), down.address(), address},
                };
                for (String[] list : lists) {
                    assertLookupFails(configOf(list), QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized",
                            "managed discovery refused (not_authorized): coordinator " + address + refusal[1],
                            refusal[2] == null ? new String[0] : new String[]{refusal[2]});
                }
            }

            // The client is closed, or its thread interrupted, while the last but one holds the lookup. That also wins over a
            // refusal before it.
            final AtomicReference<CoordinatorDiscoveryClient> client = new AtomicReference<>();
            final Thread lookupThread = Thread.currentThread();
            final CountDownLatch release = new CountDownLatch(1);
            try (MockDiscoveryServer closing = new MockDiscoveryServer(serverMtlsContext, true, session -> {
                session.readClientTextFrame();
                client.get().close();
            }); MockDiscoveryServer interrupting = new MockDiscoveryServer(serverMtlsContext, true, session -> {
                session.readClientTextFrame();
                lookupThread.interrupt();
                awaitQuietly(release);
            })) {
                client.set(new CoordinatorDiscoveryClient(configOf(forbidding.address(), closing.address(), untouched.address())));
                assertUnavailable(client.get().lookupFresh(60_000L), failed, "client_closed",
                        "managed discovery unavailable (client_closed)" + NO_FALLBACK);
                try (CoordinatorDiscoveryClient interrupted = new CoordinatorDiscoveryClient(
                        configOf(forbidding.address(), interrupting.address(), untouched.address()))) {
                    assertUnavailable(interrupted.lookupFresh(60_000L), failed, "request_cancelled",
                            "managed discovery unavailable (request_cancelled)" + NO_FALLBACK);
                } finally {
                    release.countDown();
                    Assert.assertTrue(Thread.interrupted());
                }
            }

            // Closed or interrupted while a coordinator times out: that ends the lookup before the next coordinator,
            // but after the last one the lookup still reports what it saw.
            for (boolean isClosed : new boolean[]{true, false}) {
                String code = isClosed ? "client_closed" : "request_cancelled";
                SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> new FailingSslSocket(tcp, new SocketTimeoutException("Read timed out"), () -> {
                    if (isClosed) {
                        client.get().close();
                    } else {
                        Thread.currentThread().interrupt();
                    }
                }));
                try {
                    client.set(new CoordinatorDiscoveryClient(configOf(context, first.address(), second.address())));
                    assertUnavailable(client.get().lookupFresh(60_000L), failed, code,
                            "managed discovery unavailable (" + code + ')' + NO_FALLBACK);
                    Assert.assertEquals(!isClosed, Thread.interrupted());

                    client.set(new CoordinatorDiscoveryClient(configOf(context, first.address())));
                    assertUnavailable(client.get().lookupFresh(60_000L), failed, "request_timeout",
                            FAILED + "coordinator " + first.address() + " timed out: Read timed out" + NO_FALLBACK, "SocketTimeoutException");
                    assertUnavailable(client.get().lookupFresh(60_000L), failed, code,
                            "managed discovery unavailable (" + code + ')' + NO_FALLBACK);
                } finally {
                    Assert.assertEquals(!isClosed, Thread.interrupted());
                }
            }
        }
        Assert.assertEquals(0, untouchedConnections.get());
    }

    @Test
    public void testDelayedWatchClosedInTimeConnectsNowhere() throws Exception {
        final AtomicInteger connections = new AtomicInteger();
        final RecordingHandler handler = new RecordingHandler();
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, session -> {
            handler.handle(session);
            // The watch comes back when the coordinator hangs up.
            awaitQuietly(new CountDownLatch(1));
        }) {
            @Override
            protected void beforeHandshake(SSLSocket sock) {
                connections.incrementAndGet();
            }
        }) {
            for (boolean isClientClosed : new boolean[]{false, true}) {
                CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()));
                try {
                    Set<Thread> others = watchThreads();
                    ManagedDiscoveryClient.WatchHandle watch = client.watch(null, new RecordingWatchListener(), 60_000L);
                    Set<Thread> started = watchThreads();
                    started.removeAll(others);
                    Assert.assertEquals(1, started.size());
                    if (isClientClosed) {
                        client.close();
                    } else {
                        watch.close();
                    }
                    for (Thread thread : started) {
                        thread.join(10_000L);
                        Assert.assertFalse("the watch must end with its delay", thread.isAlive());
                    }
                } finally {
                    client.close();
                }
            }
            Assert.assertEquals(0, connections.get());

            // Not closed in time.
            RecordingWatchListener listener = new RecordingWatchListener();
            long startNanos = System.nanoTime();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()));
                 ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener, 300L)) {
                Assert.assertEquals("5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue("attached after " + elapsedMs + " ms", elapsedMs >= 300L);
            }
            Assert.assertEquals(1, connections.get());
        }
    }

    /**
     * The steps of an ask are the TLS handshake, the answer to the upgrade and the reply.
     */
    @Test
    public void testEachSignOfLifeStartsANewShare() throws Exception {
        assertLeaderShares(new Object[][]{
                // the order as in testLookupShareOfTheLeaderInEveryOrder, how long each step of the leader takes, and how
                // long the last one may take: the share of the 60,000 ms that are left by then
                {"L", 60_000L},
                {"L", 20_000L, 40_000L},
                {"L", 20_000L, 10_000L, 30_000L},
                {"LS", 30_000L},
                {"LS", 20_000L, 20_000L},
                {"LS", 20_000L, 10_000L, 15_000L},
                {"LBB", 15_000L, 15_000L},
                {"LBB", 15_000L, 6_000L, 13_000L},
                {"SL", 10_000L, 5_000L, 15_000L},
                {"BBL", 30_000L},
                {"BBL", 10_000L, 25_000L},
                {"BBL", 10_000L, 10_000L, 20_000L},
                {"QS", 10_000L, 20_000L},
                {"QS", 10_000L, 5_000L, 15_000L},
                {"QB", 10_000L, 40_000L},
                {"QB", 10_000L, 10_000L, 32_000L},
                // A ping and a pong come before the reply. They start no new share.
                {"LS", 0L, 0L, 10_000L, 10_000L, 10_000L},
                {"LS", 10_000L, 5_000L, 10_000L, 10_000L, 2_500L},
        });
    }

    /**
     * The TLS socket reads the TCP socket below it. Here it does so once, when all or nearly all of the time is over.
     */
    @Test
    public void testEveryReadBelowTlsEndsAtTheDeadline() throws Exception {
        final ExecutorService pool = Executors.newCachedThreadPool();
        try {
            for (boolean isSingleByte : new boolean[]{true, false}) {
                for (long passedMillis : new long[]{60_000L, 59_900L}) {
                    final ManualClock clock = new ManualClock();
                    final SSLContext context = new ScriptedSslContext((tcpSocket, host, port, autoClose) -> new FailingSslSocket(tcpSocket, null) {
                        @Override
                        public void setSoTimeout(int timeout) throws SocketException {
                            tcpSocket.setSoTimeout(timeout);
                        }

                        @Override
                        public void startHandshake() throws IOException {
                            clock.advance(passedMillis, TimeUnit.MILLISECONDS);
                            InputStream in = tcpSocket.getInputStream();
                            throw new IOException("read " + (isSingleByte ? in.read() : in.read(new byte[1], 0, 1)));
                        }
                    });
                    try (ListeningPort silent = new ListeningPort();
                         CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, silent.address()), clock)) {
                        // The socket timeout alone is 60 s.
                        assertUnavailable(pool.submit(() -> client.lookupFresh(60_000L)).get(20, TimeUnit.SECONDS),
                                QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "request_timeout",
                                FAILED + "coordinator " + silent.address() + " timed out: <jdk>" + NO_FALLBACK, "SocketTimeoutException");
                    }
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testFinishedLookupsHoldNoSockets() throws Exception {
        final List<Socket> sockets = new ArrayList<>();
        // The TLS sockets leave the TCP sockets below open, so that only a client that still holds one closes it.
        SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            sockets.add(tcp);
            return clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, false);
        });
        try (MockDiscoveryServer replying = replying(serverMtlsContext, unavailableReply("shutdown"));
             MockDiscoveryServer refusing = answering(serverMtlsContext, httpStatus(500));
             CoordinatorDiscoveryClient replied = new CoordinatorDiscoveryClient(configOf(context, replying.address()));
             CoordinatorDiscoveryClient refused = new CoordinatorDiscoveryClient(configOf(context, refusing.address()))) {
            Assert.assertTrue(replied.lookupFresh(60_000L).isUnavailable());
            Assert.assertTrue(refused.lookupFresh(60_000L).isUnavailable());
            Assert.assertEquals(2, sockets.size());
            for (CoordinatorDiscoveryClient client : new CoordinatorDiscoveryClient[]{replied, refused}) {
                client.abortInFlightLookup(Thread.currentThread());
                client.close();
            }
            Assert.assertFalse("the client holds the socket of a lookup that got a reply", sockets.get(0).isClosed());
            Assert.assertFalse("the client holds the socket of a lookup that was refused", sockets.get(1).isClosed());
        } finally {
            for (Socket socket : sockets) {
                socket.close();
            }
        }
    }

    @Test
    public void testForeignOrDuplicateAuthorityHeaderIsRefused() throws Exception {
        String own = "X-QuestDB-Authority: " + AUTHORITY_ID + "\r\n";
        String foreign = "X-QuestDB-Authority: 01960000-0000-7000-8000-ffffffffffff\r\n";
        String[] refused = {foreign, "x-questdb-authority: \r\n", own + own, own + foreign, foreign + own};
        // The coordinator sends no such header, so its absence must be accepted.
        String[] accepted = {"", own};

        for (int i = 0; i < refused.length + accepted.length; i++) {
            boolean isRefused = i < refused.length;
            String headers = isRefused ? refused[i] : accepted[i - refused.length];
            final AtomicInteger requests = new AtomicInteger();
            final CountDownLatch thirdConnection = new CountDownLatch(3);
            // Answers every request it gets with an active primary: only the header check can stop the client.
            try (MockDiscoveryServer server = new CoordinatorUpgradeServer(headers, new ServerHandler() {
                @Override
                public void handle(ServerSession session) throws IOException {
                    thirdConnection.countDown();
                    String text = session.readClientTextFrame();
                    requests.incrementAndGet();
                    ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
                    if (text.contains("resume_after")) {
                        session.sendText(snapshotFrameJson(requestIdOf(text), cursor(1L, 5L), activeProjectionMap(binding)));
                    } else {
                        session.sendText(lookupReplyJson(requestIdOf(text), "active", cursor(1L, 5L), binding, "none"));
                    }
                }
            }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    singleEndpointConfig(server.port(), "coord-1.internal", 5_000L))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                if (isRefused) {
                    Assert.assertTrue(headers + " got " + res, res.isUnavailable());
                    Assert.assertEquals(
                            "coordinator 127.0.0.1:" + server.port() + " broke the discovery protocol: X-QuestDB-Authority header mismatch",
                            res.failure()
                    );
                    Assert.assertEquals(
                            ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                            ((ManagedProtocolException) res.failureCause()).getKind()
                    );
                } else {
                    Assert.assertTrue(headers + " got " + res, res.isActive());
                }

                RecordingWatchListener listener = new RecordingWatchListener();
                try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
                    if (isRefused) {
                        // The lookup used one connection; the watch's second one means it gave up on its first.
                        Assert.assertTrue(thirdConnection.await(10, TimeUnit.SECONDS));
                        Assert.assertEquals(headers, 0, requests.get());
                        Assert.assertNull(headers, listener.events.peek());
                    } else {
                        Assert.assertEquals("5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
                    }
                }
            }
        }
    }

    @Test
    public void testHandshakeTimeoutInsideSslExceptionIsReportedAsTimeout() throws Exception {
        SocketTimeoutException timeout = new SocketTimeoutException("Read timed out");
        SSLContext context = new ScriptedSslContext(
                (tcp, host, port, autoClose) -> new FailingSslSocket(tcp, new SSLException(timeout.getMessage(), timeout)));
        try (ListeningPort coordinator = new ListeningPort()) {
            assertLookupFails(configOf(context, coordinator.address()), QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED,
                    "request_timeout", FAILED + "coordinator " + coordinator.address() + " timed out: Read timed out" + NO_FALLBACK,
                    "SocketTimeoutException");
        }
    }

    @Test
    public void testHealthTextShowsFailuresBeforeReplies() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final int max = 16;
        try (ClosedPort down = new ClosedPort();
             MockDiscoveryServer follower = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             MockDiscoveryServer broken = answering(serverMtlsContext, httpStatus(503))) {
            String reply = "coordinator " + follower.address() + " replied authority_unavailable";
            for (int position : new int[]{0, 7, 15}) {
                String[] list = new String[max];
                Arrays.fill(list, follower.address());
                list[position] = down.address();
                QwpManagedDiscoveryUnavailableException e = assertLookupFails(configOf(list), failed, "authority_unavailable",
                        FAILED + "coordinator " + down.address() + " could not be reached: <jdk>; "
                                + String.join("; ", Collections.nCopies(max - 1, reply)) + NO_FALLBACK,
                        "ConnectFailedException <- ConnectException");
                assertHealthTextIsCut(e, FAILED + "coordinator " + down.address() + " could not be reached: "
                        + e.getCause().getCause().getMessage() + "; ");
            }

            String[] list = new String[max];
            Arrays.fill(list, follower.address());
            assertHealthTextIsCut(
                    assertLookupFails(configOf(list), QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable",
                            NO_PRIMARY + String.join("; ", Collections.nCopies(max, reply)) + NO_FALLBACK),
                    NO_PRIMARY + reply + "; ");

            Arrays.fill(list, broken.address());
            String failure = "coordinator " + broken.address() + " answered: HTTP upgrade refused with status 503";
            assertHealthTextIsCut(
                    assertLookupFails(configOf(list), failed, "authority_unavailable",
                            FAILED + String.join("; ", Collections.nCopies(max, failure)) + NO_FALLBACK,
                            Collections.nCopies(max, "UpgradeRefusedException").toArray(new String[0])),
                    FAILED + failure + "; " + failure + "; ");
        }

        // A text of the JDK that fills the rest alone still leaves the coordinator's address.
        String longText = String.join(" ", Collections.nCopies(30, "PKIX path"));
        SSLContext context = new ScriptedSslContext(
                (tcp, host, port, autoClose) -> new FailingSslSocket(tcp, new SSLHandshakeException(longText)));
        String failure = " failed the TLS handshake: " + longText;
        try (ListeningPort first = new ListeningPort(); ListeningPort second = new ListeningPort()) {
            assertHealthTextIsCut(
                    assertLookupFails(configOf(context, first.address(), second.address()), failed, "authority_unavailable",
                            FAILED + "coordinator " + first.address() + failure + "; coordinator " + second.address() + failure + NO_FALLBACK,
                            "ConnectFailedException <- SSLHandshakeException", "ConnectFailedException <- SSLHandshakeException"),
                    FAILED + "coordinator " + first.address() + " failed the TLS handshake: PKIX path PKIX path ");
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
                    Assert.assertTrue("SAN " + matchingSans[i] + " must match server cert", res.isActive());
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
    public void testInterruptEndsALookupWhileACoordinatorTrickles() throws Exception {
        for (String step : TricklingCoordinator.STEPS) {
            final AtomicBoolean isInterrupted = new AtomicBoolean();
            final AtomicReference<ManagedDiscoveryClient.LookupResult> result = new AtomicReference<>();
            try (TricklingCoordinator trickling = new TricklingCoordinator(step);
                 ListeningPort next = new ListeningPort();
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(trickling.address(), next.address()))) {
                Thread lookup = new Thread(() -> {
                    result.set(client.lookupFresh(60_000L));
                    isInterrupted.set(Thread.currentThread().isInterrupted());
                }, "trickled-lookup");
                lookup.setDaemon(true);
                lookup.start();
                trickling.awaitTrickle();
                lookup.interrupt();
                // The share of the trickling coordinator is 30 s.
                lookup.join(10_000L);
                Assert.assertFalse(step, lookup.isAlive());
                assertUnavailable(result.get(), QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "request_cancelled",
                        "managed discovery unavailable (request_cancelled)" + NO_FALLBACK);
                Assert.assertTrue("the caller must see the interrupt", isInterrupted.get());
            }
        }
    }

    @Test
    public void testInterruptedReadOfTheTlsFilesIsNotTheirFault() throws Exception {
        final RotationPki pki = new RotationPki();
        final Path dir = tmp.newFolder("interrupted-read").toPath();
        final ManualClock clock = new ManualClock();
        // The client reads the clock three times between its last check for an interrupt and the files.
        final AtomicInteger readingsUntilInterrupt = new AtomicInteger();
        final LongSupplier interruptingClock = () -> {
            if (readingsUntilInterrupt.getAndDecrement() == 1) {
                Thread.currentThread().interrupt();
            }
            return clock.getAsLong();
        };
        pki.write(dir, pki.first);
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, new RecordingHandler());
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     CoordinatorDiscoveryConfig.fromConnectString(connectString(dir, server.port())), interruptingClock)) {
            TestUtils.LeakProneCode lookup = () -> {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("got " + res, res.isActive());
            };
            // Only JDK 8 lets an interrupt end the read of a file.
            TestUtils.LeakProneCode interruptedLookup = () -> {
                readingsUntilInterrupt.set(3);
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("the interrupt must stay visible to the caller", Thread.interrupted());
                Assert.assertEquals("request_cancelled", res.reason());
            };
            assertWarnings(interruptedLookup);
            assertWarnings(lookup);

            // It is no new reason either, after which the old one would be logged again.
            pki.second.writeKey(dir, "client.key");
            assertWarnings(lookup, "the private key in discovery_tls_key does not match the first certificate in discovery_tls_cert");
            assertWarnings(interruptedLookup);
            assertWarnings(lookup);
        }
    }

    @Test
    public void testLookupFailureNamesCoordinatorAndCause() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final QwpManagedDiscoveryUnavailableException.Reason quorum = QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE;
        final QwpManagedDiscoveryUnavailableException.Reason refused = QwpManagedDiscoveryUnavailableException.Reason.REFUSED;
        final String brokeOff = " did not complete the TLS handshake, it may have rejected the client certificate: ";

        // Closed port.
        try (ClosedPort down = new ClosedPort()) {
            assertLookupFails(configOf(down.address()), failed, "authority_unavailable",
                    FAILED + "coordinator " + down.address() + " could not be reached: <jdk>" + NO_FALLBACK,
                    "ConnectFailedException <- ConnectException");
        }

        // Mistyped host name.
        assertLookupFails(configOf("no-such-host.invalid:9012"), failed, "authority_unavailable",
                FAILED + "coordinator no-such-host.invalid:9012 could not be reached: unknown host no-such-host.invalid" + NO_FALLBACK,
                "ConnectFailedException <- UnknownHostException");

        // Windows-formatted UnknownHostException ("No such host is known (<host>)") must normalize identically on all OSes.
        final UnknownHostException windowsUhe = new UnknownHostException("No such host is known (no-such-host.invalid)");
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                configOf("no-such-host.invalid:9012"),
                System::nanoTime,
                host -> {
                    throw windowsUhe;
                })) {
            QwpManagedDiscoveryUnavailableException e = assertUnavailable(
                    client.lookupFresh(60_000L),
                    failed,
                    "authority_unavailable",
                    FAILED + "coordinator no-such-host.invalid:9012 could not be reached: unknown host no-such-host.invalid" + NO_FALLBACK,
                    "ConnectFailedException <- UnknownHostException"
            );
            Throwable normalizedUhe = e.getCause().getCause();
            Assert.assertTrue(normalizedUhe instanceof UnknownHostException);
            Assert.assertEquals("no-such-host.invalid", normalizedUhe.getMessage());
            Assert.assertSame(windowsUhe, normalizedUhe.getCause());
        }

        // Coordinator certificate from a CA that tls_roots does not hold.
        try (MockDiscoveryServer rogue = new MockDiscoveryServer(untrustedServerContext, false, null)) {
            assertLookupFails(configOf(rogue.address()), failed, "authority_unavailable",
                    FAILED + "coordinator " + rogue.address() + " failed the TLS handshake: <jdk>" + NO_FALLBACK,
                    "ConnectFailedException <- SSLHandshakeException");
        }

        // Coordinator certificate for another host.
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null)) {
            assertLookupFails(singleEndpointConfig(server.port(), "wrong-coord.internal", 5_000L), failed, "authority_unavailable",
                    FAILED + "coordinator " + server.address()
                            + " failed the TLS handshake: server certificate SAN did not match expected identity 'wrong-coord.internal'"
                            + NO_FALLBACK,
                    "ConnectFailedException <- IOException");
        }

        // The coordinator resets, closes or refuses the connection in the TLS handshake. Only the reset can hide a
        // rejected client certificate: an alert says what is wrong, and a clean close comes before the certificate.
        try (BrokenHandshakeServer server = new BrokenHandshakeServer(new byte[0], true)) {
            assertLookupFails(configOf(server.address()), failed, "authority_unavailable",
                    FAILED + "coordinator " + server.address() + brokeOff + "<jdk>" + NO_FALLBACK,
                    "ConnectFailedException <- SocketException");
        }
        for (byte[] answer : new byte[][]{{}, HANDSHAKE_FAILURE_ALERT}) {
            try (BrokenHandshakeServer server = new BrokenHandshakeServer(answer, false)) {
                QwpManagedDiscoveryUnavailableException e = assertLookupFails(configOf(server.address()), failed, "authority_unavailable",
                        FAILED + "coordinator " + server.address() + " failed the TLS handshake: <jdk>" + NO_FALLBACK,
                        "ConnectFailedException <- SSLHandshakeException");
                Assert.assertEquals(e.getMessage(), answer.length > 0, e.getMessage().contains("handshake_failure"));
            }
        }

        // Errors that depend on the JDK or the network, thrown by the client's own sockets.
        final Object[][] socketErrors = {
                // whether connect() throws it or startHandshake(), the error, code, text, name
                {true, new SocketTimeoutException("connect timed out"), "request_timeout", " timed out: connect timed out", "SocketTimeoutException"},
                {true, new NoRouteToHostException("No route to host"), "authority_unavailable", " could not be reached: No route to host",
                        "ConnectFailedException <- NoRouteToHostException"},
                {false, new SocketException("Broken pipe"), "authority_unavailable", brokeOff + "Broken pipe", "ConnectFailedException <- SocketException"},
                {false, new SSLException("Connection reset", new SocketException("Connection reset")), "authority_unavailable",
                        brokeOff + "Connection reset", "ConnectFailedException <- SocketException"},
                {false, new SSLHandshakeException("No appropriate protocol"), "authority_unavailable",
                        " failed the TLS handshake: No appropriate protocol", "ConnectFailedException <- SSLHandshakeException"},
                {false, new SSLException("handshake timed out", new SocketTimeoutException("Read timed out")), "request_timeout",
                        " timed out: Read timed out", "SocketTimeoutException"},
        };
        for (Object[] row : socketErrors) {
            boolean isConnectError = (Boolean) row[0];
            SSLContext context = isConnectError ? clientMtlsContext : new ScriptedSslContext(
                    (tcp, host, port, autoClose) -> new FailingSslSocket(tcp, (IOException) row[1]));
            try (ListeningPort coordinator = new ListeningPort()) {
                final AtomicInteger dialAttempts = new AtomicInteger();
                CoordinatorDiscoveryClient.SocketConnector connector = isConnectError
                        ? (socket, endpoint, timeoutMs) -> {
                    Assert.assertEquals(coordinator.port(), endpoint.getPort());
                    dialAttempts.incrementAndGet();
                    throw (IOException) row[1];
                }
                        : Socket::connect;
                assertLookupFails(configOf(context, coordinator.address()), System::nanoTime, connector,
                        failed, (String) row[2],
                        FAILED + "coordinator " + coordinator.address() + row[3] + NO_FALLBACK, (String) row[4]);
                if (isConnectError) {
                    Assert.assertEquals(1, dialAttempts.get());
                }
            }
        }

        // Client certificate from a CA the coordinator does not trust. In TLS 1.3 the alert follows the handshake; the
        // coordinator keeps the TCP connection open here, because closing it can destroy the alert.
        RotationPki pki = new RotationPki();
        CertAndKey alien = ManagedTestPki.issueLeaf(
                ManagedTestPki.createCa("other-ca"), "alien", new String[]{"sender.test"}, null, null);
        SSLContext alienContext = LeafCertificateIdentity.buildMtlsSslContext(
                Collections.singletonList(pki.ca.cert), Collections.singletonList(alien.cert), alien.privateKey);
        SSLContext serverContext = pki.serverContext();
        try (ServerSocket serverSocket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            Thread server = new Thread(() -> {
                try (Socket plain = serverSocket.accept()) {
                    plain.setSoTimeout(10_000);
                    SSLSocket tls = (SSLSocket) serverContext.getSocketFactory().createSocket(plain, "127.0.0.1", plain.getPort(), false);
                    tls.setUseClientMode(false);
                    tls.setNeedClientAuth(true);
                    try {
                        tls.startHandshake();
                    } catch (IOException expected) {
                        while (plain.getInputStream().read() >= 0) {
                            // wait for the client to close
                        }
                    }
                } catch (IOException ignored) {
                    // the client's assertions tell
                }
            }, "alerting-coordinator");
            server.setDaemon(true);
            server.start();
            String address = "127.0.0.1:" + serverSocket.getLocalPort();
            QwpManagedDiscoveryUnavailableException e = assertLookupFails(
                    CoordinatorDiscoveryConfig.builder(SCOPE, alienContext).addEndpoint("wss://" + address + "/v1/discovery").build(),
                    failed, "authority_unavailable",
                    FAILED + "coordinator " + address + " rejected the TLS connection (coordinator may require discovery.auth=mtls): <jdk>" + NO_FALLBACK,
                    "ConnectFailedException <- SSLHandshakeException");
            Assert.assertTrue(e.getMessage(), e.getMessage().contains("Received fatal alert"));
            server.join(10_000L);
        }

        // Disconnect instead of an upgrade response.
        assertLookupFails(answering(serverMtlsContext, ""), failed, "authority_unavailable",
                FAILED + "coordinator {} closed the connection without an answer, it may have rejected the client"
                        + " certificate: EOF before end of HTTP upgrade response headers" + NO_FALLBACK,
                "ConnectFailedException <- EOFException");

        // HTTP answers that another coordinator may not give.
        Object[][] httpFailures = {
                // status, code sent, reason, code, text
                {500, null, failed, "authority_unavailable", FAILED + "coordinator {} answered: HTTP upgrade refused with status 500"},
                {404, null, failed, "authority_unavailable", FAILED + "coordinator {} answered: HTTP upgrade refused with status 404"},
                {503, null, failed, "authority_unavailable", FAILED + "coordinator {} answered: HTTP upgrade refused with status 503"},
                {503, "persistence_uncertain", failed, "persistence_uncertain",
                        FAILED + "coordinator {} answered: HTTP upgrade refused with status 503 (persistence_uncertain)"},
                {503, "authority_unavailable", quorum, "authority_unavailable",
                        NO_PRIMARY + "coordinator {} answered: HTTP upgrade refused with status 503 (authority_unavailable)"},
                {429, null, failed, "capacity_exhausted", FAILED + "coordinator {} answered: HTTP upgrade refused with status 429"},
                {429, "capacity_exhausted", failed, "capacity_exhausted",
                        FAILED + "coordinator {} answered: HTTP upgrade refused with status 429 (capacity_exhausted)"},
        };
        for (Object[] row : httpFailures) {
            int status = (Integer) row[0];
            String answer = row[1] == null ? httpStatus(status) : httpError(status, (String) row[1]);
            boolean isRetryable = status == 429
                    || (status == 503 && (row[1] == null || "authority_unavailable".equals(row[1])));
            ManualClock budget = new ManualClock();
            assertLookupFails(isRetryable ? stayingBusy(serverMtlsContext, budget, answer) : answering(serverMtlsContext, answer), budget,
                    (QwpManagedDiscoveryUnavailableException.Reason) row[2], (String) row[3], row[4] + NO_FALLBACK, "UpgradeRefusedException");
        }

        // HTTP refusals, without a code and with one.
        Object[][] httpRefusals = {
                {400, "invalid_message"}, {401, "unauthenticated"}, {403, "not_authorized"}, {409, "authority_mismatch"},
                {413, "invalid_message"}, {415, "invalid_message"}, {422, "invalid_message"},
        };
        for (Object[] row : httpRefusals) {
            assertLookupFails(answering(serverMtlsContext, httpStatus((Integer) row[0])), refused, (String) row[1],
                    "managed discovery refused (" + row[1] + "): coordinator {} answered: HTTP upgrade refused with status " + row[0],
                    "UpgradeRefusedException");
        }
        assertLookupFails(answering(serverMtlsContext, httpError(403, "identity_conflict")), refused, "identity_conflict",
                "managed discovery refused (identity_conflict): coordinator {} answered: HTTP upgrade refused with status 403"
                        + " (identity_conflict)", "UpgradeRefusedException");
        assertLookupFails(answering(serverMtlsContext, "HTTP/1.1 302 X\r\nLocation: wss://other.test/\r\nContent-Length: 0\r\n\r\n"),
                refused, "not_authorized",
                "managed discovery refused (not_authorized): coordinator {} redirected: coordinator discovery endpoint attempted"
                        + " HTTP redirect (302)", "ManagedProtocolException");

        // Disconnects and protocol violations after the upgrade.
        assertLookupFails(replying(serverMtlsContext, null), failed, "authority_unavailable",
                FAILED + "coordinator {} dropped the connection before answering: EOF reading WebSocket frame" + NO_FALLBACK, "EOFException");
        assertLookupFails(replying(serverMtlsContext, lookupReplyJson("$ID", "sideways", null, null, "none")), failed, "authority_unavailable",
                FAILED + "coordinator {} broke the discovery protocol: unknown lookup outcome: sideways" + NO_FALLBACK, "ManagedProtocolException");

        // Answers without a primary.
        Object[][] replies = {
                // reply, reason, code, text
                {unavailableReply("authority_unavailable"), quorum, "authority_unavailable",
                        NO_PRIMARY + "coordinator {} replied authority_unavailable" + NO_FALLBACK},
                {wireErrorReplyJson("$ID", "authority_unavailable"), quorum, "authority_unavailable",
                        NO_PRIMARY + "coordinator {} replied authority_unavailable" + NO_FALLBACK},
                {unavailableReply("capacity_exhausted"), failed, "capacity_exhausted",
                        FAILED + "coordinator {} replied capacity_exhausted" + NO_FALLBACK},
                {wireErrorReplyJson("$ID", "capacity_exhausted"), failed, "capacity_exhausted",
                        FAILED + "coordinator {} replied capacity_exhausted" + NO_FALLBACK},
                {wireErrorReplyJson("$ID", "rate_limited"), failed, "rate_limited", FAILED + "coordinator {} replied rate_limited" + NO_FALLBACK},
                {unavailableReply("request_timeout"), failed, "request_timeout", FAILED + "coordinator {} replied request_timeout" + NO_FALLBACK},
                {unavailableReply("shutdown"), failed, "shutdown", FAILED + "coordinator {} replied shutdown" + NO_FALLBACK},
                {lookupReplyJson("$ID", "refused", null, null, "binding_unverified"), refused, "not_authorized",
                        "managed discovery refused (not_authorized): coordinator {} replied binding_unverified"},
                {wireErrorReplyJson("$ID", "authority_mismatch"), refused, "authority_mismatch",
                        "managed discovery refused (authority_mismatch): coordinator {} replied authority_mismatch"},
        };
        for (Object[] row : replies) {
            boolean isBusy = "capacity_exhausted".equals(row[2])
                    || "rate_limited".equals(row[2])
                    || "authority_unavailable".equals(row[2]);
            ManualClock budget = new ManualClock();
            assertLookupFails(isBusy ? stayingBusy(serverMtlsContext, budget, (String) row[0]) : replying(serverMtlsContext, (String) row[0]), budget,
                    (QwpManagedDiscoveryUnavailableException.Reason) row[1], (String) row[2], (String) row[3]);
        }
        Object[][] closeFrames = {
                {new byte[]{0x03, (byte) 0xE9}, " (close code 1001)"}, {new byte[]{0x03, (byte) 0xF0}, " (close code 1008)"}, {new byte[0], ""},
        };
        for (Object[] row : closeFrames) {
            final ManualClock budget = new ManualClock();
            final AtomicInteger closeAsks = new AtomicInteger();
            assertLookupFails(new MockDiscoveryServer(serverMtlsContext, true, session -> {
                if (closeAsks.incrementAndGet() >= 2) {
                    budget.advance(1, TimeUnit.HOURS);
                }
                session.readClientTextFrame();
                session.sendFrame(0x8, (byte[]) row[0]);
            }), budget, failed, "authority_unavailable", FAILED + "coordinator {} closed the connection before answering" + row[1] + NO_FALLBACK);
            if (!" (close code 1001)".equals(row[1])) {
                Assert.assertEquals("non-1001 close must not retry: " + row[1], 1, closeAsks.get());
            } else {
                Assert.assertEquals("1001 close must retry on single endpoint", 2, closeAsks.get());
            }
        }

        // Silence instead of the TLS handshake, of the upgrade response and of the reply. The first ends with the
        // socket's own timeout, the others when the coordinator advances the clock.
        try (ServerSocket silent = new ServerSocket(0, 4, InetAddress.getByName("127.0.0.1"));
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     configOf("127.0.0.1:" + silent.getLocalPort()), new ManualClock())) {
            assertUnavailable(client.lookupFresh(300L), failed, "request_timeout",
                    FAILED + "coordinator 127.0.0.1:" + silent.getLocalPort() + " timed out: <jdk>" + NO_FALLBACK, "SocketTimeoutException");
        }
        final CountDownLatch release = new CountDownLatch(1);
        final ManualClock clock = new ManualClock();
        try (MockDiscoveryServer silentUpgrade = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) {
                clock.advance(1, TimeUnit.MINUTES);
                awaitQuietly(release);
            }
        }; MockDiscoveryServer silentReply = new MockDiscoveryServer(serverMtlsContext, true, session -> {
            session.readClientTextFrame();
            clock.advance(1, TimeUnit.MINUTES);
            awaitQuietly(release);
        }); CoordinatorDiscoveryClient upgradeClient = new CoordinatorDiscoveryClient(configOf(silentUpgrade.address()), clock);
             CoordinatorDiscoveryClient replyClient = new CoordinatorDiscoveryClient(configOf(silentReply.address()), clock)) {
            assertUnavailable(upgradeClient.lookupFresh(60_000L), failed, "request_timeout",
                    FAILED + "coordinator " + silentUpgrade.address() + " timed out: <jdk>" + NO_FALLBACK, "SocketTimeoutException");
            assertUnavailable(replyClient.lookupFresh(60_000L), failed, "request_timeout",
                    FAILED + "coordinator " + silentReply.address() + " did not answer the lookup in time" + NO_FALLBACK);
        } finally {
            release.countDown();
        }

        // A closed client.
        CoordinatorDiscoveryClient closedClient = new CoordinatorDiscoveryClient(configOf("127.0.0.1:1"));
        closedClient.close();
        assertUnavailable(closedClient.lookupFresh(5_000L), failed, "client_closed",
                "managed discovery unavailable (client_closed)" + NO_FALLBACK);
    }

    @Test
    public void testLookupFailureReportsEveryCoordinatorInAnyOrder() throws Exception {
        final ManualClock clock = new ManualClock();
        try (ClosedPort down1 = new ClosedPort();
             ClosedPort down2 = new ClosedPort();
             MockDiscoveryServer follower1 = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             MockDiscoveryServer follower2 = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             MockDiscoveryServer uninitialized = answering(serverMtlsContext, httpError(503, "authority_unavailable"));
             MockDiscoveryServer broken = answering(serverMtlsContext, httpStatus(503));
             MockDiscoveryServer busy = stayingBusy(serverMtlsContext, clock, httpError(429, "capacity_exhausted"));
             MockDiscoveryServer busyReply = stayingBusy(serverMtlsContext, clock, unavailableReply("capacity_exhausted"));
             MockDiscoveryServer closing = new MockDiscoveryServer(serverMtlsContext, true, session -> {
                 session.readClientTextFrame();
                 session.sendFrame(0x8, new byte[]{0x03, (byte) 0xE9});
             });
             MockDiscoveryServer stopping = replying(serverMtlsContext, unavailableReply("shutdown"))) {
            // name -> address, text, error
            Map<String, String[]> coordinators = new HashMap<>();
            coordinators.put("down1", new String[]{down1.address(), "could not be reached: <jdk>", "ConnectFailedException <- ConnectException"});
            coordinators.put("down2", new String[]{down2.address(), "could not be reached: <jdk>", "ConnectFailedException <- ConnectException"});
            coordinators.put("follower1", new String[]{follower1.address(), "replied authority_unavailable"});
            coordinators.put("follower2", new String[]{follower2.address(), "replied authority_unavailable"});
            coordinators.put("uninitialized", new String[]{uninitialized.address(),
                    "answered: HTTP upgrade refused with status 503 (authority_unavailable)", "UpgradeRefusedException"});
            coordinators.put("broken", new String[]{broken.address(),
                    "answered: HTTP upgrade refused with status 503", "UpgradeRefusedException"});
            coordinators.put("busy", new String[]{busy.address(),
                    "answered: HTTP upgrade refused with status 429 (capacity_exhausted)", "UpgradeRefusedException"});
            coordinators.put("busyReply", new String[]{busyReply.address(), "replied capacity_exhausted"});
            coordinators.put("closing", new String[]{closing.address(), "closed the connection before answering (close code 1001)"});
            coordinators.put("stopping", new String[]{stopping.address(), "replied shutdown"});

            String[][] cases = {
                    // listed, reason, code, order in the text, errors: the cause and then the suppressed ones
                    // The leader cannot be used, the followers are healthy.
                    {"down1 follower1 follower2", "LOOKUP_FAILED", "authority_unavailable", "down1 follower1 follower2", "down1"},
                    {"follower1 down1 follower2", "LOOKUP_FAILED", "authority_unavailable", "down1 follower1 follower2", "down1"},
                    {"follower1 follower2 down1", "LOOKUP_FAILED", "authority_unavailable", "down1 follower1 follower2", "down1"},
                    {"busy follower1 follower2", "LOOKUP_FAILED", "capacity_exhausted", "busy follower1 follower2", "busy"},
                    {"follower1 busy follower2", "LOOKUP_FAILED", "capacity_exhausted", "busy follower1 follower2", "busy"},
                    {"follower1 follower2 busy", "LOOKUP_FAILED", "capacity_exhausted", "busy follower1 follower2", "busy"},
                    {"busyReply follower1 follower2", "LOOKUP_FAILED", "capacity_exhausted", "busyReply follower1 follower2", ""},
                    {"follower1 busyReply follower2", "LOOKUP_FAILED", "capacity_exhausted", "busyReply follower1 follower2", ""},
                    {"follower1 follower2 busyReply", "LOOKUP_FAILED", "capacity_exhausted", "busyReply follower1 follower2", ""},
                    {"broken follower1", "LOOKUP_FAILED", "authority_unavailable", "broken follower1", "broken"},
                    {"follower1 broken", "LOOKUP_FAILED", "authority_unavailable", "broken follower1", "broken"},
                    // Two of three are down, the survivor has no quorum.
                    {"follower1 down1 down2", "LOOKUP_FAILED", "authority_unavailable", "down1 down2 follower1", "down1 down2"},
                    {"down1 follower1 down2", "LOOKUP_FAILED", "authority_unavailable", "down1 down2 follower1", "down1 down2"},
                    {"down1 down2 follower1", "LOOKUP_FAILED", "authority_unavailable", "down1 down2 follower1", "down1 down2"},
                    {"down2 down1 follower1", "LOOKUP_FAILED", "authority_unavailable", "down2 down1 follower1", "down2 down1"},
                    // Every coordinator replies: no quorum, no policy, or a healthy cluster without its leader in the list.
                    {"follower1 follower2", "QUORUM_UNAVAILABLE", "authority_unavailable", "follower1 follower2", ""},
                    {"follower2 follower1", "QUORUM_UNAVAILABLE", "authority_unavailable", "follower2 follower1", ""},
                    {"follower1 uninitialized", "QUORUM_UNAVAILABLE", "authority_unavailable", "follower1 uninitialized", "uninitialized"},
                    {"uninitialized follower1", "QUORUM_UNAVAILABLE", "authority_unavailable", "uninitialized follower1", "uninitialized"},
                    {"uninitialized uninitialized", "QUORUM_UNAVAILABLE", "authority_unavailable", "uninitialized uninitialized",
                            "uninitialized uninitialized"},
                    // Different failures: the first one decides, also when only a later one has an error.
                    {"busy down1", "LOOKUP_FAILED", "capacity_exhausted", "busy down1", "busy down1"},
                    {"down1 busy", "LOOKUP_FAILED", "authority_unavailable", "down1 busy", "down1 busy"},
                    {"stopping follower1 down1", "LOOKUP_FAILED", "shutdown", "stopping down1 follower1", "down1"},
                    {"down1 follower1 stopping", "LOOKUP_FAILED", "authority_unavailable", "down1 stopping follower1", "down1"},
                    {"closing stopping follower1", "LOOKUP_FAILED", "authority_unavailable", "closing stopping follower1", ""},
                    {"follower1 stopping closing", "LOOKUP_FAILED", "shutdown", "stopping closing follower1", ""},
                    // The error behind a mere reply never stands for a failure.
                    {"uninitialized stopping", "LOOKUP_FAILED", "shutdown", "stopping uninitialized", ""},
                    {"uninitialized down1", "LOOKUP_FAILED", "authority_unavailable", "down1 uninitialized", "down1"},
            };
            for (String[] row : cases) {
                List<String> addresses = new ArrayList<>();
                for (String name : row[0].split(" ")) {
                    addresses.add(coordinators.get(name)[0]);
                }
                List<String> texts = new ArrayList<>();
                for (String name : row[3].split(" ")) {
                    texts.add("coordinator " + coordinators.get(name)[0] + ' ' + coordinators.get(name)[1]);
                }
                List<String> errors = new ArrayList<>();
                for (String name : row[4].isEmpty() ? new String[0] : row[4].split(" ")) {
                    errors.add(coordinators.get(name)[2]);
                }
                QwpManagedDiscoveryUnavailableException.Reason reason = QwpManagedDiscoveryUnavailableException.Reason.valueOf(row[1]);
                assertLookupFails(configOf(addresses.toArray(new String[0])), clock, reason, row[2],
                        (reason == QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE ? NO_PRIMARY : FAILED)
                                + String.join("; ", texts) + NO_FALLBACK,
                        errors.toArray(new String[0]));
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
                Assert.assertTrue(first.isActive());
                Assert.assertEquals(bindingA, first.binding());
                Assert.assertEquals(cursor(1L, 5L), first.cursor());
                Assert.assertNotNull("mTLS client certificate must have been presented", capturedClientDn.get());
                Assert.assertTrue(capturedClientDn.get().contains("CN=client-ingest-1"));
                Assert.assertEquals(AUTHORITY_ID, capturedAuthorityHdr.get());
                Assert.assertEquals("ingest-client-1", capturedIdentityHdr.get());

                // Switch to no_active -> fresh lookup MUST observe no_active (no cached fallback).
                serveActive.set(false);
                ManagedDiscoveryClient.LookupResult second = client.lookupFresh(5_000L);
                Assert.assertTrue(second.isNoActive());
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
                Assert.assertTrue("429 on coordinator 0 must fail over to healthy coordinator 1", res.isActive());
                Assert.assertEquals(bindingB, res.binding());
            }
        }

        // 2. WebSocket WireErrorReply transient codes ("capacity_exhausted", "rate_limited", "authority_unavailable")
        //    must fail over to healthy peer; non-transient WireErrorReply ("not_authorized") returns REFUSED.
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
                    Assert.assertTrue("WireErrorReply " + code + " must fail over to healthy peer", res.isActive());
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
                    Assert.assertTrue("shared client must serve follow-up lookup after abortInFlightLookup",
                            followUp.isActive());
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
        try (ClosedPort down = new ClosedPort();
             MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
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
                    .addEndpoint("wss://" + down.address() + "/v1/discovery", "coord-1.internal")
                    .addEndpoint("wss://127.0.0.1:" + healthy.port() + "/v1/discovery", "coord-1.internal")
                    .clientIdentity("ingest-client-1")
                    .staleThresholdMillis(5_000L)
                    .maxHttpHeaderBytes(16_384)
                    .maxFrameBytes(65_536)
                    .build();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.LookupResult result = client.lookupFresh(5_000L);
                Assert.assertTrue(result.isActive());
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
                Assert.assertTrue(client.lookupFresh(5_000L).isActive());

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

    /**
     * One letter per coordinator, in the listed order: L leader, Q leader that is busy when it is asked first, B busy
     * twice and a follower after that, F follower, S silent, H busy and then silent, R refuses the client. Three go silent
     * later, and each step before that takes 10,000 ms: T after the TLS handshake, U after the upgrade, E in the middle of
     * its error response to the upgrade.
     */
    @Test
    public void testLookupShareOfTheLeaderInEveryOrder() throws Exception {
        assertLeaderShares(new Object[][]{
                // the order, no time for the TLS handshake of the leader, how many of the 60,000 ms it gets for the upgrade
                {"L", 0L, 60_000L},
                {"BL", 0L, 30_000L},
                {"SL", 0L, 30_000L},
                {"BBL", 0L, 30_000L},
                {"BLB", 0L, 30_000L},
                {"BLF", 0L, 30_000L},
                {"BLS", 0L, 30_000L},
                {"LBB", 0L, 20_000L},
                {"BFL", 0L, 30_000L},
                {"FBL", 0L, 30_000L},
                {"SBL", 0L, 20_000L},
                {"BSL", 0L, 15_000L},
                {"BBBBL", 0L, 30_000L},
                {"BBLBB", 0L, 20_000L},
                // A refusal takes no time from the others, and is final.
                {"RL", 0L, 60_000L},
                {"LR", 0L, 30_000L},
                {"RSL", 0L, 30_000L},
                {"RLB", 0L, 30_000L},
                {"BRL", 0L, 30_000L},
                {"QR", 0L, 60_000L},
                // The leader is asked again after the last coordinator.
                {"Q", 0L, 60_000L},
                {"QF", 0L, 60_000L},
                {"QS", 0L, 30_000L},
                {"QFS", 0L, 30_000L},
                {"QSS", 0L, 15_000L},
                {"QB", 0L, 48_000L},
                {"BQ", 0L, 48_000L},
                {"QBB", 0L, 48_000L},
                {"SQB", 0L, 32_000L},
                {"QBS", 0L, 24_000L},
                {"BQS", 0L, 24_000L},
                {"QBBBS", 0L, 24_000L},
                // A coordinator that goes silent after a sign of life costs a new share of the time that is left then.
                {"TL", 0L, 25_000L},
                {"UL", 0L, 20_000L},
                {"EL", 0L, 25_000L},
                {"BTL", 0L, 12_500L},
                {"QT", 0L, 25_000L},
                {"QU", 0L, 20_000L},
                {"QTT", 0L, 7_500L},
                // A busy coordinator that goes silent does not keep the others from another chance.
                {"HQ", 0L, 9_600L},
                {"HQS", 0L, 4_800L},
        });
    }

    @Test
    public void testLookupSharesTheTimeBetweenTheCoordinatorsStillToAsk() throws Exception {
        final ManualClock clock = new ManualClock();
        final List<Integer> timeouts = new ArrayList<>();
        final AtomicInteger sockets = new AtomicInteger();
        final AtomicInteger realSockets = new AtomicInteger();
        final AtomicReference<String> realPorts = new AtomicReference<>("");
        SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            sockets.incrementAndGet();
            if (realPorts.get().contains(":" + port) && realSockets.getAndIncrement() < 2) {
                return clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose);
            }
            return new FailingSslSocket(tcp, new SocketException("Broken pipe")) {
                @Override
                public void setSoTimeout(int timeout) {
                    timeouts.add(timeout);
                }
            };
        });
        final AtomicBoolean slowFirstConnect = new AtomicBoolean();
        final AtomicInteger slowFirstDialHits = new AtomicInteger();
        try (ListeningPort broken = new ListeningPort();
             ScriptedCoordinator busy1 = new ScriptedCoordinator(serverMtlsContext, httpStatus(429));
             ScriptedCoordinator busy2 = new ScriptedCoordinator(serverMtlsContext, httpStatus(429));
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     configOf(context, busy1.address(), broken.address(), busy2.address()),
                     clock,
                     InetAddress::getAllByName,
                     (socket, endpoint, timeoutMs) -> {
                         if (slowFirstConnect.get() && endpoint.getPort() == busy1.port()) {
                             slowFirstDialHits.incrementAndGet();
                             clock.advance(6, TimeUnit.SECONDS);
                         }
                         socket.connect(endpoint, timeoutMs);
                     })) {
            // Every coordinator fails for good.
            Assert.assertTrue(client.lookupFresh(60_000L).isUnavailable());
            Assert.assertEquals(Arrays.asList(20_000, 30_000, 60_000), timeouts);

            // The first and the last are busy at first, and only they are asked again: the first gets four fifths of the
            // time while the other one waits, the other one all of it.
            timeouts.clear();
            sockets.set(0);
            realPorts.set(":" + busy1.port() + ":" + busy2.port());
            Assert.assertTrue(client.lookupFresh(60_000L).isUnavailable());
            Assert.assertEquals(Arrays.asList(30_000, 48_000, 60_000), timeouts);
            Assert.assertEquals(5, sockets.get());

            // A slow TCP connect uses up the share of the first one, because the kernel accepts it for a coordinator that
            // hangs. All fail for good again.
            timeouts.clear();
            slowFirstConnect.set(true);
            Assert.assertTrue(client.lookupFresh(60_000L).isUnavailable());
            Assert.assertEquals(1, slowFirstDialHits.get());
            Assert.assertEquals(Arrays.asList(14_000, 27_000, 54_000), timeouts);
        }
    }

    @Test
    public void testLookupThatRunsOutOfTimeNamesTheUntriedCoordinators() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final String notTried = " was not tried, the lookup ran out of time first";
        final ManualClock clock = new ManualClock();

        // The time is over before the first coordinator.
        LongSupplier hourly = () -> {
            clock.advance(1, TimeUnit.HOURS);
            return clock.getAsLong();
        };
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf("127.0.0.1:1", "127.0.0.1:2"), hourly)) {
            assertUnavailable(client.lookupFresh(60_000L), failed, "request_timeout",
                    FAILED + "coordinator 127.0.0.1:1" + notTried + "; coordinator 127.0.0.1:2" + notTried + NO_FALLBACK);
        }

        // The first coordinator uses all of it.
        final List<InetSocketAddress> dialed = new ArrayList<>();
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                configOf("127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"),
                clock,
                InetAddress::getAllByName,
                (socket, endpoint, timeoutMs) -> {
                    dialed.add(endpoint);
                    if (endpoint.getPort() == 1) {
                        clock.advance(1, TimeUnit.HOURS);
                        throw new ConnectException("Connection refused");
                    }
                    throw new AssertionError("unexpected dial to " + endpoint);
                })) {
            assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable",
                    FAILED + "coordinator 127.0.0.1:1 could not be reached: Connection refused; coordinator 127.0.0.1:2" + notTried
                            + "; coordinator 127.0.0.1:3" + notTried + NO_FALLBACK,
                    "ConnectFailedException <- ConnectException");
            Assert.assertEquals(
                    Collections.singletonList(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 1)),
                    dialed
            );
        }

        // A follower replies in time, the second coordinator uses up the rest.
        final AtomicInteger sockets = new AtomicInteger();
        SSLContext slowSecondSocket = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            if (sockets.incrementAndGet() == 2) {
                clock.advance(1, TimeUnit.HOURS);
            }
            return clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose);
        });
        try (MockDiscoveryServer follower = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             MockDiscoveryServer slow = replying(serverMtlsContext, unavailableReply("authority_unavailable"));
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     configOf(slowSecondSocket, follower.address(), slow.address(), "127.0.0.1:3"), clock)) {
            assertUnavailable(client.lookupFresh(60_000L), failed, "request_timeout",
                    FAILED + "coordinator " + slow.address() + " timed out: discovery TLS handshake budget exhausted; coordinator 127.0.0.1:3"
                            + notTried + "; coordinator " + follower.address() + " replied authority_unavailable" + NO_FALLBACK,
                    "SocketTimeoutException");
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

            //        So does HTTP 421 of a node that is no longer the primary: the next lookup names another one.
            assertManagedUpgradeRefusal(
                    cfg,
                    binding,
                    "HTTP/1.1 421 Misdirected Request\r\n"
                            + "Connection: close\r\n"
                            + "Content-Length: 0\r\n\r\n",
                    421,
                    "invalid_message",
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
    public void testOnlyBusyCoordinatorsAreAskedAgain() throws Exception {
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final String activeReply = lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none");
        try (ClosedPort down = new ClosedPort();
             ScriptedCoordinator active = new ScriptedCoordinator(serverMtlsContext, activeReply);
             ScriptedCoordinator broken = new ScriptedCoordinator(serverMtlsContext, httpStatus(503));
             ScriptedCoordinator busy = new ScriptedCoordinator(serverMtlsContext, unavailableReply("capacity_exhausted"));
             ScriptedCoordinator busyOnce = new ScriptedCoordinator(serverMtlsContext, httpStatus(429), activeReply);
             ScriptedCoordinator follower = new ScriptedCoordinator(serverMtlsContext, unavailableReply("authority_unavailable"));
             ScriptedCoordinator untouched = new ScriptedCoordinator(serverMtlsContext, activeReply)) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(
                    down.address(), follower.address(), busyOnce.address(), broken.address(), busy.address()))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
            }
            Assert.assertEquals(1, follower.asks.get());
            Assert.assertEquals(2, busyOnce.asks.get());
            Assert.assertEquals(1, broken.asks.get());
            Assert.assertEquals("the primary was known before", 1, busy.asks.get());

            // An active coordinator needs no second attempt at the busy one before it.
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(
                    busy.address(), active.address(), untouched.address()))) {
                Assert.assertTrue(client.lookupFresh(60_000L).isActive());
            }
            Assert.assertEquals(2, busy.asks.get());
            Assert.assertEquals(1, active.asks.get());
            Assert.assertEquals(0, untouched.asks.get());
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
            sm.onSnapshot(nullDbCursor, snapshotActive(bindingA), System.nanoTime());
            Assert.fail("ACTIVE watch snapshot with null cursor.database_id must throw DATABASE_MISMATCH");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_MISMATCH, e.getKind());
        }

        // 8. Conflicting watch snapshot at a duplicate cursor index (including across resnapshot)
        //    MUST throw CONFLICTING_HISTORY rather than silently overwriting the committed view.
        CoordinatorWatchStateMachine smDup = new CoordinatorWatchStateMachine(SCOPE, DATABASE_ID, 5_000L);
        ManagedCursor c60 = cursor(1L, 60L);
        smDup.onSnapshot(c60, snapshotActive(bindingA), System.nanoTime());
        smDup.onResnapshotRequired();
        try {
            smDup.onSnapshot(c60, snapshotNoActive("forked"), System.nanoTime());
            Assert.fail("conflicting duplicate-cursor resnapshot must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        try {
            smDup.validateResumeAttachSnapshot(c60, snapshotNoActive("forked"));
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
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
    public void testRefusalDoesNotHideTheOtherCoordinators() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason refused = QwpManagedDiscoveryUnavailableException.Reason.REFUSED;
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final String activeReply = lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none");
        final String[][] refusals = {
                // answer, code, text, error
                {httpError(403, "not_authorized"), "not_authorized", " answered: HTTP upgrade refused with status 403 (not_authorized)",
                        "UpgradeRefusedException"},
                {httpStatus(302), "not_authorized", " redirected: coordinator discovery endpoint attempted HTTP redirect (302)",
                        "ManagedProtocolException"},
                {lookupReplyJson("$ID", "refused", null, null, "binding_unverified"), "not_authorized", " replied binding_unverified"},
                {wireErrorReplyJson("$ID", "authority_mismatch"), "authority_mismatch", " replied authority_mismatch"},
                // The reason is that of a busy coordinator, which would be asked again.
                {lookupReplyJson("$ID", "refused", null, null, "capacity_exhausted"), "capacity_exhausted", " replied capacity_exhausted"},
        };
        for (int i = 0; i < refusals.length; i++) {
            final String[] refusal = refusals[i];
            final String[] errors = Arrays.copyOfRange(refusal, 3, refusal.length);
            final ManualClock clock = new ManualClock();
            try (ScriptedCoordinator refusing = new ScriptedCoordinator(serverMtlsContext, refusal[0]);
                 ScriptedCoordinator refusingToo = new ScriptedCoordinator(serverMtlsContext, refusals[(i + 1) % refusals.length][0]);
                 ScriptedCoordinator follower = new ScriptedCoordinator(serverMtlsContext, unavailableReply("authority_unavailable"));
                 ScriptedCoordinator active = new ScriptedCoordinator(serverMtlsContext, activeReply);
                 ScriptedCoordinator noActive = new ScriptedCoordinator(
                         serverMtlsContext, lookupReplyJson("$ID", "no_active", cursor(1L, 5L), null, "boot_pending"));
                 ScriptedCoordinator busyOnce = new ScriptedCoordinator(serverMtlsContext, httpStatus(429), activeReply);
                 ScriptedCoordinator busy = stayingBusy(serverMtlsContext, clock, httpStatus(429));
                 ScriptedCoordinator untouched = new ScriptedCoordinator(serverMtlsContext, activeReply)) {
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(
                        refusing.address(), follower.address(), active.address(), untouched.address()))) {
                    for (int lookup = 1; lookup <= 3; lookup++) {
                        ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                        Assert.assertTrue(refusal[0] + ", got " + res, res.isActive());
                        Assert.assertEquals(binding, res.binding());
                        Assert.assertEquals(refusal[0], lookup, refusing.asks.get());
                    }
                }
                Assert.assertEquals(0, untouched.asks.get());

                assertLookupFails(configOf(refusing.address(), noActive.address()),
                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "boot_pending",
                        "no active primary published (boot_pending)");
                Assert.assertEquals(refusal[0], 4, refusing.asks.get());

                // The refusing one is not asked again with the busy one.
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(refusing.address(), busyOnce.address()))) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                    Assert.assertTrue(refusal[0] + ", got " + res, res.isActive());
                }
                Assert.assertEquals(refusal[0], 5, refusing.asks.get());
                Assert.assertEquals(2, busyOnce.asks.get());

                // Without a primary the first refusal decides, but only after the busy one had its chances.
                final String text = "managed discovery refused (" + refusal[1] + "): coordinator " + refusing.address() + refusal[2];
                assertLookupFails(configOf(refusing.address(), refusingToo.address()), refused, refusal[1], text, errors);
                Assert.assertEquals(refusal[0], 6, refusing.asks.get());
                Assert.assertEquals(1, refusingToo.asks.get());
                assertLookupFails(configOf(follower.address(), refusing.address(), busy.address()), clock, refused, refusal[1], text, errors);
                Assert.assertEquals(refusal[0], 7, refusing.asks.get());
                Assert.assertEquals(2, busy.asks.get());
            }
        }
    }

    @Test
    public void testRotatedCertificateIsPresentedWhenWatchReattaches() throws Exception {
        RotationPki pki = new RotationPki();
        Path dir = tmp.newFolder("watch-rotation").toPath();
        pki.write(dir, pki.first);
        final RecordingHandler handler = new RecordingHandler();
        final CountDownLatch dropFirst = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger connections = new AtomicInteger();
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                boolean isFirst = connections.getAndIncrement() == 0;
                handler.handle(session);
                awaitQuietly(isFirst ? dropFirst : release);
            }
        }); CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()))) {
            RecordingWatchListener listener = new RecordingWatchListener();
            try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
                Assert.assertEquals("5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
                pki.write(dir, pki.otherIdentity);
                dropFirst.countDown();
                Assert.assertEquals("resnapshot watch_disconnected", listener.events.poll(10, TimeUnit.SECONDS));
                Assert.assertEquals("5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
                Assert.assertEquals(Arrays.asList("CN=cert-1 sender.test", "CN=cert-3 Other.test"), handler.presented);
            }
        } finally {
            dropFirst.countDown();
            release.countDown();
        }
    }

    @Test
    public void testRotatedCertificateIsPresentedWithoutRestart() throws Exception {
        RotationPki pki = new RotationPki();
        Path dir = tmp.newFolder("rotation").toPath();
        pki.write(dir, pki.first);
        RecordingHandler handler = new RecordingHandler();
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, handler);
             CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()));
             CoordinatorDiscoveryClient pinned = CoordinatorDiscoveryClient.fromConnectString(
                     connectString(dir, server.port()) + "discovery_identity=sender.test;")) {
            SSLContext initialContext = client.config().sslContext();
            Assert.assertEquals("CN=cert-1 sender.test", lookupAndGetPresented(client, handler));

            // The same bytes, even in new files, keep the TLS session: a resumed session keeps its creation time.
            pki.write(dir, pki.first);
            Assert.assertEquals("CN=cert-1 sender.test", lookupAndGetPresented(client, handler));
            Assert.assertEquals(handler.sessionCreationTimes.get(0), handler.sessionCreationTimes.get(1));

            pki.write(dir, pki.second);
            Assert.assertEquals("CN=cert-2 sender.test", lookupAndGetPresented(client, handler));
            Assert.assertEquals("CN=cert-2 sender.test", lookupAndGetPresented(pinned, handler));
            Assert.assertEquals("sender.test", client.resolvedIdentity());

            // A certificate for another identity: followed, unless the connect string names the identity.
            pki.write(dir, pki.otherIdentity);
            Assert.assertEquals("CN=cert-3 Other.test", lookupAndGetPresented(client, handler));
            Assert.assertEquals("Other.test", client.resolvedIdentity());
            Assert.assertEquals("the config stays as built", "sender.test", client.config().clientIdentity());
            Assert.assertSame("the config stays as built", initialContext, client.config().sslContext());
            Assert.assertEquals("CN=cert-2 sender.test", lookupAndGetPresented(pinned, handler));
            Assert.assertEquals("sender.test", pinned.resolvedIdentity());
            pki.write(dir, pki.first);
            Assert.assertEquals("CN=cert-1 sender.test", lookupAndGetPresented(pinned, handler));
        }
    }

    @Test
    public void testRotatedRootsAreTrustedWithoutRestart() throws Exception {
        RotationPki pki = new RotationPki();
        Path dir = tmp.newFolder("roots-rotation").toPath();
        pki.write(dir, pki.first);
        CertAndKey newCa = ManagedTestPki.createCa("new-coordinator-ca");
        CertAndKey newServerLeaf = ManagedTestPki.issueLeaf(newCa, "coord", null, null, new String[]{"127.0.0.1"});
        RecordingHandler handler = new RecordingHandler();
        try (MockDiscoveryServer server = new MockDiscoveryServer(
                TestC5DiscoveryServer.buildServerSslContext(newServerLeaf, pki.ca), true, handler);
             CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()))) {
            ManagedDiscoveryClient.LookupResult untrusted = client.lookupFresh(5_000L);
            Assert.assertTrue("got " + untrusted, untrusted.isUnavailable());
            Assert.assertTrue(untrusted.failure(), untrusted.failure().contains(" failed the TLS handshake: "));

            newCa.writeCert(dir, "ca.pem");
            Assert.assertEquals("CN=cert-1 sender.test", lookupAndGetPresented(client, handler));
        }
    }

    @Test
    public void testSilentCoordinatorLeavesTimeToAskABusyOneAgain() throws Exception {
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final String activeReply = lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none");
        try (ScriptedCoordinator busyOnce = new ScriptedCoordinator(serverMtlsContext, httpStatus(429), activeReply);
             ScriptedCoordinator follower = new ScriptedCoordinator(serverMtlsContext, unavailableReply("authority_unavailable"));
             ListeningPort silent = new ListeningPort();
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(
                     busyOnce.address(), follower.address(), silent.address()))) {
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
            Assert.assertTrue("got " + res, res.isActive());
            Assert.assertEquals(binding, res.binding());
            Assert.assertEquals(2, busyOnce.asks.get());
            Assert.assertEquals(1, follower.asks.get());
        }
    }

    /**
     * All coordinators answer at once, but the client is busy for longer than the share of the first one while it checks the
     * certificate of that one.
     */
    @Test
    public void testSlowClientReadsWhatHadArrivedByTheDeadline() throws Exception {
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final ManualClock clock = new ManualClock();
        final AtomicReference<Socket> tcpSocket = new AtomicReference<>();
        // Explicitly negotiate TLS 1.3 (1-RTT handshake): on JDK 8, SSLContext.getInstance("TLS") defaults to TLS 1.2
        // (2-RTT), where the server's ChangeCipherSpec/Finished flight cannot arrive until after checkServerTrusted() returns.
        final SSLContext tls13ServerContext = buildSslContext("TLSv1.3", new File(pkiDir, "server.p12"), new File(pkiDir, "trust.p12"));
        final SSLContext slowContext = buildSslContext("TLSv1.3", new File(pkiDir, "client.p12"), new X509TrustManager() {
            @Override
            public void checkClientTrusted(X509Certificate[] chain, String authType) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void checkServerTrusted(X509Certificate[] chain, String authType) {
                try {
                    // The signature and the end of the handshake are still to be read, each in a record of its own. For a
                    // key of 2048 bits they take 302 and 90 bytes on JDK 25, or 286 and 74 without the padding of 16 bytes.
                    // With 330 bytes both have started to arrive, and each is sent in one write.
                    awaitAvailable(tcpSocket.get().getInputStream(), 330);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
                clock.advance(30_001, TimeUnit.MILLISECONDS);
            }

            @Override
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
        });
        final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            boolean isFirst = tcpSocket.compareAndSet(null, tcp);
            SSLSocket socket = (SSLSocket) (isFirst ? slowContext : clientMtlsContext).getSocketFactory().createSocket(tcp, host, port, autoClose);
            if (isFirst) {
                socket.setEnabledProtocols(new String[]{"TLSv1.3"});
            }
            return socket;
        });
        final ExecutorService pool = Executors.newCachedThreadPool();
        try (ScriptedCoordinator active = new ScriptedCoordinator(
                tls13ServerContext, lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none"));
             ScriptedCoordinator follower = new ScriptedCoordinator(serverMtlsContext, unavailableReply("authority_unavailable"));
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     configOf(context, active.address(), follower.address()), clock)) {
            ManagedDiscoveryClient.LookupResult res = pool.submit(() -> client.lookupFresh(60_000L)).get(20, TimeUnit.SECONDS);
            Assert.assertTrue("got " + res, res.isActive());
            Assert.assertEquals(binding, res.binding());
            Assert.assertEquals(0, follower.asks.get());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * The coordinator can echo a configured value where a code belongs.
     */
    @Test
    public void testTextInPlaceOfACodeIsNotShown() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final QwpManagedDiscoveryUnavailableException.Reason refused = QwpManagedDiscoveryUnavailableException.Reason.REFUSED;
        final String violation = FAILED + "coordinator {} broke the discovery protocol: ";
        final String longest = String.join("", Collections.nCopies(45, "z"));
        for (String text : new String[]{longest + 'z', "Private_Text", "private-text", "private text"}) {
            String length = "a text of " + text.length() + " characters, not shown" + NO_FALLBACK;
            Object[][] cases = {
                    // the coordinator, reason, code, text, errors
                    {replying(serverMtlsContext, unavailableReply(text)), failed, "malformed_code",
                            FAILED + "coordinator {} replied malformed_code" + NO_FALLBACK},
                    {replying(serverMtlsContext, wireErrorReplyJson("$ID", text)), refused, "malformed_code",
                            "managed discovery refused (malformed_code): coordinator {} replied malformed_code"},
                    {replying(serverMtlsContext, lookupReplyJson("$ID", "refused", null, null, text)), refused, "not_authorized",
                            "managed discovery refused (not_authorized): coordinator {} replied malformed_code"},
                    {replying(serverMtlsContext, lookupReplyJson("$ID", "no_active", cursor(1L, 5L), null, text)),
                            QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "malformed_code",
                            "no active primary published (malformed_code)"},
                    {answering(serverMtlsContext, httpError(403, text)), refused, "malformed_code",
                            "managed discovery refused (malformed_code): coordinator {} answered: HTTP upgrade refused with status 403"
                                    + " (malformed_code)", "UpgradeRefusedException"},
                    {answering(serverMtlsContext, httpError(503, text)), failed, "malformed_code",
                            FAILED + "coordinator {} answered: HTTP upgrade refused with status 503 (malformed_code)" + NO_FALLBACK,
                            "UpgradeRefusedException"},
                    {answering(serverMtlsContext, "HTTP/1.1 " + text + "\r\n\r\n"), failed, "authority_unavailable",
                            violation + "malformed HTTP/1.1 status line" + NO_FALLBACK, "ManagedProtocolException"},
                    {answering(serverMtlsContext, "HTTP/1.1 abc " + text + "\r\n\r\n"), failed, "authority_unavailable",
                            violation + "invalid HTTP status code" + NO_FALLBACK, "ManagedProtocolException"},
                    {replying(serverMtlsContext, lookupReplyJson(text, "active", null, null, "none")), failed, "authority_unavailable",
                            violation + "lookup reply request_id mismatch" + NO_FALLBACK, "ManagedProtocolException"},
                    {replying(serverMtlsContext, lookupReplyJson("$ID", text, null, null, "none")), failed, "authority_unavailable",
                            violation + "unknown lookup outcome: " + length, "ManagedProtocolException"},
                    {replying(serverMtlsContext, unavailableReply("shutdown").replace("mc/1", text)), failed, "authority_unavailable",
                            violation + "unsupported mc/1 format: " + length, "ManagedProtocolException"},
            };
            for (Object[] row : cases) {
                try (MockDiscoveryServer server = (MockDiscoveryServer) row[0];
                     CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()))) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                    QwpManagedDiscoveryUnavailableException e = assertUnavailable(
                            res, (QwpManagedDiscoveryUnavailableException.Reason) row[1], (String) row[2],
                            ((String) row[3]).replace("{}", server.address()), Arrays.copyOfRange(row, 4, row.length, String[].class));
                    StringWriter shown = new StringWriter();
                    e.printStackTrace(new PrintWriter(shown, true));
                    Assert.assertFalse(e.getMessage(), LeafCertificateIdentityTest.hasPartOf(shown + res.toString(), text));
                }
            }
        }

        // A code is shown up to 45 characters. A missing one still means that the coordinator cannot name the primary.
        assertLookupFails(replying(serverMtlsContext, unavailableReply(longest)), failed, longest,
                FAILED + "coordinator {} replied " + longest + NO_FALLBACK);
        ManualClock budget = new ManualClock();
        assertLookupFails(stayingBusy(serverMtlsContext, budget, unavailableReply("")), budget,
                QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE,
                "authority_unavailable", NO_PRIMARY + "coordinator {} replied authority_unavailable" + NO_FALLBACK);
    }

    @Test
    public void testTlsSocketIsCreatedOnTheConnectionWithTheConfiguredHost() throws Exception {
        List<String> calls = new ArrayList<>();
        SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            calls.add(host + ' ' + port + ' ' + autoClose + ' ' + tcp.isConnected());
            return new FailingSslSocket(tcp, new SSLHandshakeException("the test ends here")) {
                @Override
                public void close() throws IOException {
                    calls.add("closed");
                    super.close();
                }
            };
        });
        SSLContext noSockets = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            throw new SSLException("the test ends here");
        });
        String[][] hosts = {
                // address to listen on, host of the endpoint, host that the TLS provider gets
                {"127.0.0.1", "127.0.0.1", "127.0.0.1"},
                {"127.0.0.1", "localhost", "localhost"},
                {"::1", "[::1]", "::1"},
        };
        for (String[] row : hosts) {
            ListeningPort coordinator;
            try {
                coordinator = new ListeningPort(row[0]);
            } catch (IOException e) {
                Assert.assertEquals("a system without IPv6", "::1", row[0]);
                continue;
            }
            try {
                String address = row[1] + ':' + coordinator.port();
                String message = FAILED + "coordinator " + address + " failed the TLS handshake: the test ends here" + NO_FALLBACK;
                assertLookupFails(configOf(context, address), QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED,
                        "authority_unavailable", message, "ConnectFailedException <- SSLHandshakeException");
                Assert.assertEquals(Arrays.asList(row[2] + ' ' + coordinator.port() + " true true", "closed"), calls);
                calls.clear();
                assertLookupFails(configOf(noSockets, address), QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED,
                        "authority_unavailable", message, "ConnectFailedException <- SSLException");
                for (int i = 0; i < 2; i++) {
                    try (Socket accepted = coordinator.socket.accept()) {
                        accepted.setSoTimeout(10_000);
                        Assert.assertEquals("the client must close the connection", -1, accepted.getInputStream().read());
                    }
                }
            } finally {
                coordinator.close();
            }
        }
    }

    @Test
    public void testTricklingCoordinatorGetsNoMoreTimeThanASilentOne() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final String[][] rows = {
                // the step in which it trickles, and what a lookup reports that asks only this coordinator: code, text, error
                {"handshake", "request_timeout", " timed out: <jdk>", "SocketTimeoutException"},
                {"upgrade", "request_timeout", " timed out: <jdk>", "SocketTimeoutException"},
                {"error body", "authority_unavailable", " answered: HTTP upgrade refused with status 503", "UpgradeRefusedException"},
                {"reply", "request_timeout", " did not answer the lookup in time"},
        };
        final ExecutorService pool = Executors.newCachedThreadPool();
        final List<Closeable> open = new ArrayList<>();
        try {
            ScriptedCoordinator active = new ScriptedCoordinator(
                    serverMtlsContext, lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none"));
            open.add(active);
            final List<TricklingCoordinator> coordinators = new ArrayList<>();
            final List<Future<ManagedDiscoveryClient.LookupResult>> results = new ArrayList<>();
            for (String[] row : rows) {
                for (boolean isAlone : new boolean[]{true, false}) {
                    TricklingCoordinator trickling = new TricklingCoordinator(row[0]);
                    open.add(trickling);
                    coordinators.add(trickling);
                    CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                            isAlone ? configOf(trickling.address()) : configOf(trickling.address(), active.address()));
                    open.add(client::close);
                    results.add(pool.submit(() -> client.lookupFresh(5_000L)));
                }
            }
            for (int i = 0; i < rows.length; i++) {
                // The coordinators would trickle for more than ten minutes.
                String[] row = rows[i];
                assertUnavailable(results.get(2 * i).get(30, TimeUnit.SECONDS), failed, row[1],
                        FAILED + "coordinator " + coordinators.get(2 * i).address() + row[2] + NO_FALLBACK, Arrays.copyOfRange(row, 3, row.length));
                ManagedDiscoveryClient.LookupResult res = results.get(2 * i + 1).get(30, TimeUnit.SECONDS);
                Assert.assertTrue(row[0] + ", got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                coordinators.get(2 * i).awaitTrickle();
                coordinators.get(2 * i + 1).awaitTrickle();
            }
            Assert.assertEquals(rows.length, active.asks.get());
        } finally {
            for (Closeable closeable : open) {
                closeable.close();
            }
            pool.shutdownNow();
        }
    }

    @Test
    public void testUnusableFilesKeepTheLastGoodCertificateUntilFixed() throws Exception {
        final RotationPki pki = new RotationPki();
        final CertAndKey next = pki.second;
        final CertAndKey noSan = ManagedTestPki.issueLeaf(pki.ca, "no-san", null, null, null);
        final CertAndKey twoSans = ManagedTestPki.issueLeaf(pki.ca, "two-sans", new String[]{"a.test", "b.test"}, null, null);
        final String nextChain = next.certPem() + pki.ca.certPem();

        // Columns: what is wrong, then the new content of ca.pem, client.pem and client.key.
        // "" empties a file, null deletes it, and KEEP leaves it as it was.
        final String keep = "KEEP";
        String[][] cases = {
                {"certificate rotated before its key", keep, next.certPem(), keep},
                {"key rotated before its certificate", keep, keep, next.keyPem()},
                {"certificate missing", keep, null, next.keyPem()},
                {"certificate empty", keep, "", next.keyPem()},
                {"certificate truncated", keep, half(next.certPem()), next.keyPem()},
                {"chain truncated in its second certificate", keep,
                        nextChain.substring(0, next.certPem().length() + pki.ca.certPem().length() / 2), next.keyPem()},
                {"chain truncated in its last line", keep, nextChain.trim().substring(0, nextChain.trim().length() - 9), next.keyPem()},
                {"key missing", keep, next.certPem(), null},
                {"key empty", keep, next.certPem(), ""},
                {"key truncated", keep, next.certPem(), half(next.keyPem())},
                {"roots missing", null, next.certPem(), next.keyPem()},
                {"roots empty", "", next.certPem(), next.keyPem()},
                {"roots truncated", half(pki.ca.certPem()), next.certPem(), next.keyPem()},
                {"certificate without an identity", keep, noSan.certPem(), noSan.keyPem()},
                {"certificate with two identities", keep, twoSans.certPem(), twoSans.keyPem()},
        };
        RecordingHandler handler = new RecordingHandler();
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, handler)) {
            for (int i = 0; i < cases.length; i++) {
                String name = cases[i][0];
                Path dir = tmp.newFolder("unusable-" + i).toPath();
                pki.write(dir, pki.first);
                try (CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, server.port()))) {
                    String[] files = {"ca.pem", "client.pem", "client.key"};
                    for (int f = 0; f < files.length; f++) {
                        String content = cases[i][f + 1];
                        if (content == null) {
                            Files.delete(dir.resolve(files[f]));
                        } else if (!keep.equals(content)) {
                            ManagedTestPki.writePem(dir, files[f], content);
                        }
                    }
                    Assert.assertEquals(name, "CN=cert-1 sender.test", lookupAndGetPresented(client, handler));
                    Assert.assertEquals(name, "sender.test", client.resolvedIdentity());

                    pki.write(dir, next);
                    Assert.assertEquals(name, "CN=cert-2 sender.test", lookupAndGetPresented(client, handler));
                }
            }
        }
    }

    @Test
    public void testUnusableTlsFilesAreNamedInLookupFailures() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final QwpManagedDiscoveryUnavailableException.Reason quorum = QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE;
        final QwpManagedDiscoveryUnavailableException.Reason refused = QwpManagedDiscoveryUnavailableException.Reason.REFUSED;
        final String mismatch = "; the TLS files on disk are unusable: the private key in discovery_tls_key does not match the first certificate in discovery_tls_cert";
        final String dropped = " closed the connection without an answer, it may have rejected the client certificate: <jdk>";
        final String eof = "ConnectFailedException <- EOFException";
        final String handshake = "ConnectFailedException <- SSLHandshakeException";
        final RotationPki pki = new RotationPki();
        final SSLContext server = pki.serverContext();
        final CertAndKey otherCa = ManagedTestPki.createCa("other-coordinator-ca");
        final CertAndKey untrustedLeaf = ManagedTestPki.issueLeaf(otherCa, "coord", null, null, new String[]{"127.0.0.1"});
        final CertAndKey otherNameLeaf = ManagedTestPki.issueLeaf(pki.ca, "coord", new String[]{"other.test"}, null, new String[]{"127.0.0.2"});
        final CertAndKey noSanLeaf = ManagedTestPki.issueLeaf(pki.ca, "localhost", null, null, null);
        final ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
        final Path dir = tmp.newFolder("unusable-tls-files").toPath();
        final ManualClock clock = new ManualClock();

        try (ClosedPort down = new ClosedPort();
             MockDiscoveryServer dropping1 = answering(server, "");
             MockDiscoveryServer dropping2 = answering(server, "");
             BrokenHandshakeServer resetting = new BrokenHandshakeServer(new byte[0], true);
             BrokenHandshakeServer leaving = new BrokenHandshakeServer(new byte[0], false);
             BrokenHandshakeServer alerting = new BrokenHandshakeServer(HANDSHAKE_FAILURE_ALERT, false);
             MockDiscoveryServer untrusted = answering(TestC5DiscoveryServer.buildServerSslContext(untrustedLeaf, pki.ca), "");
             MockDiscoveryServer otherName = answering(TestC5DiscoveryServer.buildServerSslContext(otherNameLeaf, pki.ca), "");
             MockDiscoveryServer noSan = answering(TestC5DiscoveryServer.buildServerSslContext(noSanLeaf, pki.ca), "");
             MockDiscoveryServer follower = stayingBusy(server, clock, unavailableReply("authority_unavailable"));
             MockDiscoveryServer busy = stayingBusy(server, clock, httpStatus(429));
             MockDiscoveryServer closing = new MockDiscoveryServer(server, true, session -> {
                 session.readClientTextFrame();
                 session.sendFrame(0x8, new byte[]{0x03, (byte) 0xF0});
             });
             MockDiscoveryServer unauthenticated = answering(server, httpStatus(401));
             MockDiscoveryServer forbidding = answering(server, httpStatus(403));
             MockDiscoveryServer conflicting = answering(server, httpStatus(409));
             MockDiscoveryServer redirecting = answering(server, httpStatus(302));
             MockDiscoveryServer unverified = replying(server, lookupReplyJson("$ID", "refused", null, null, "binding_unverified"));
             MockDiscoveryServer invalid = replying(server, lookupReplyJson("$ID", "refused", null, null, "invalid_message"));
             MockDiscoveryServer noActive = replying(server, lookupReplyJson("$ID", "no_active", cursor(1L, 5L), null, "boot_pending"));
             MockDiscoveryServer active = replying(server, lookupReplyJson("$ID", "active", cursor(1L, 5L), binding, "none"))) {
            String noSanAddress = "localhost:" + noSan.port();
            String answered = " answered: HTTP upgrade refused with status ";
            Object[][] cases = {
                    // addresses, reason, code, text, errors
                    // Connections that the old certificate or the old roots can have ended.
                    {dropping1.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + dropping1.address() + dropped + mismatch + NO_FALLBACK, eof},
                    {resetting.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + resetting.address()
                                    + " did not complete the TLS handshake, it may have rejected the client certificate: <jdk>" + mismatch + NO_FALLBACK,
                            "ConnectFailedException <- SocketException"},
                    {leaving.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + leaving.address() + " failed the TLS handshake: <jdk>" + mismatch + NO_FALLBACK, handshake},
                    {alerting.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + alerting.address() + " failed the TLS handshake: <jdk>" + mismatch + NO_FALLBACK, handshake},
                    {untrusted.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + untrusted.address() + " failed the TLS handshake: <jdk>" + mismatch + NO_FALLBACK, handshake},
                    // The note follows all failures, and one of them is enough.
                    {follower.address() + ',' + dropping1.address() + ',' + down.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + dropping1.address() + dropped + "; coordinator " + down.address() + " could not be reached: <jdk>"
                                    + mismatch + "; coordinator " + follower.address() + " replied authority_unavailable" + NO_FALLBACK,
                            eof, "ConnectFailedException <- ConnectException"},
                    {down.address() + ',' + dropping1.address() + ',' + dropping2.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + down.address() + " could not be reached: <jdk>; coordinator " + dropping1.address() + dropped
                                    + "; coordinator " + dropping2.address() + dropped + mismatch + NO_FALLBACK,
                            "ConnectFailedException <- ConnectException", eof, eof},
                    // Failures that have another reason.
                    {down.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + down.address() + " could not be reached: <jdk>" + NO_FALLBACK,
                            "ConnectFailedException <- ConnectException"},
                    {otherName.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + otherName.address() + " failed the TLS handshake: <jdk>" + NO_FALLBACK, handshake},
                    {noSanAddress, failed, "authority_unavailable",
                            FAILED + "coordinator " + noSanAddress
                                    + " failed the TLS handshake: server certificate SAN did not match expected identity 'localhost'" + NO_FALLBACK,
                            "ConnectFailedException <- IOException"},
                    {busy.address(), failed, "capacity_exhausted",
                            FAILED + "coordinator " + busy.address() + answered + 429 + NO_FALLBACK, "UpgradeRefusedException"},
                    {closing.address(), failed, "authority_unavailable",
                            FAILED + "coordinator " + closing.address() + " closed the connection before answering (close code 1008)" + NO_FALLBACK},
                    {follower.address(), quorum, "authority_unavailable",
                            NO_PRIMARY + "coordinator " + follower.address() + " replied authority_unavailable" + NO_FALLBACK},
                    {noActive.address(), QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, "boot_pending",
                            "no active primary published (boot_pending)"},
                    // Refusals, of the certificate and of something else.
                    {unauthenticated.address(), refused, "unauthenticated",
                            "managed discovery refused (unauthenticated): coordinator " + unauthenticated.address() + answered + 401 + mismatch,
                            "UpgradeRefusedException"},
                    {forbidding.address(), refused, "not_authorized",
                            "managed discovery refused (not_authorized): coordinator " + forbidding.address() + answered + 403 + mismatch,
                            "UpgradeRefusedException"},
                    {unverified.address(), refused, "not_authorized",
                            "managed discovery refused (not_authorized): coordinator " + unverified.address() + " replied binding_unverified" + mismatch},
                    {conflicting.address(), refused, "authority_mismatch",
                            "managed discovery refused (authority_mismatch): coordinator " + conflicting.address() + answered + 409,
                            "UpgradeRefusedException"},
                    {invalid.address(), refused, "invalid_message",
                            "managed discovery refused (invalid_message): coordinator " + invalid.address() + " replied invalid_message"},
                    {redirecting.address(), refused, "not_authorized",
                            "managed discovery refused (not_authorized): coordinator " + redirecting.address()
                                    + " redirected: coordinator discovery endpoint attempted HTTP redirect (302)", "ManagedProtocolException"},
            };
            for (Object[] row : cases) {
                pki.write(dir, pki.first);
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        CoordinatorDiscoveryConfig.fromConnectString(connectString(dir, (String) row[0])), clock)) {
                    pki.second.writeKey(dir, "client.key");
                    assertUnavailable(client.lookupFresh(60_000L), (QwpManagedDiscoveryUnavailableException.Reason) row[1], (String) row[2],
                            (String) row[3], Arrays.copyOfRange(row, 4, row.length, String[].class));
                }
            }

            // An active primary, then other reasons, repaired files and a closed client.
            pki.write(dir, pki.first);
            try (CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, active.address()))) {
                pki.second.writeKey(dir, "client.key");
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("got " + res, res.isActive());
                Assert.assertNull(res.failure());
            }
            pki.write(dir, pki.first);
            CoordinatorDiscoveryClient client = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, dropping1.address()));
            try {
                String failure = FAILED + "coordinator " + dropping1.address() + dropped;
                pki.second.writeKey(dir, "client.key");
                assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable", failure + mismatch + NO_FALLBACK, eof);

                Path cert = dir.resolve("client.pem");
                Files.delete(cert);
                assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable",
                        failure + "; the TLS files on disk are unusable: failed to read discovery_tls_cert from '" + cert + "': " + cert + NO_FALLBACK, eof);

                // Only the exceptions of this package are known not to quote the files.
                CertAndKey rsa = ManagedTestPki.issueLeaf(pki.ca, "rsa", new String[]{"sender.test"}, null, null, true);
                pki.write(dir, rsa);
                // Its RSA signatures fail with an unchecked exception, as those of a defective hardware token do.
                ScriptedProvider defective = new ScriptedProvider("SHA256withRSA");
                defective.failingStep = "sign";
                defective.failure = new ProviderException("quotes the key");
                Security.insertProviderAt(defective, 1);
                try {
                    assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable",
                            failure + "; the TLS files on disk are unusable: cannot check that the private key in discovery_tls_key matches"
                                    + " the certificate in discovery_tls_cert: java.security.ProviderException" + NO_FALLBACK, eof);
                } finally {
                    Security.removeProvider(defective.getName());
                }

                pki.write(dir, pki.first);
                assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable", failure + NO_FALLBACK, eof);

                pki.second.writeKey(dir, "client.key");
                assertUnavailable(client.lookupFresh(60_000L), failed, "authority_unavailable", failure + mismatch + NO_FALLBACK, eof);
            } finally {
                client.close();
            }
            assertUnavailable(client.lookupFresh(60_000L), failed, "client_closed",
                    "managed discovery unavailable (client_closed)" + NO_FALLBACK);
        }
    }

    @Test
    public void testUnusableTlsFilesLeaveRoomForFailuresInHealthText() throws Exception {
        final QwpManagedDiscoveryUnavailableException.Reason failed = QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED;
        final RotationPki pki = new RotationPki();
        final Path dir = tmp.newFolder("a-folder-name-that-is-long-enough-to-fill-the-text-when-an-error-repeats-it").toPath();
        final Path cert = dir.resolve("client.pem");
        final String note = "; the TLS files on disk are unusable: failed to read discovery_tls_cert from '" + cert + "': " + cert;
        final String eof = "ConnectFailedException <- EOFException";
        final String dropped = " closed the connection without an answer, it may have rejected the client certificate: EOF before end of"
                + " HTTP upgrade response headers";
        final List<Closeable> servers = new ArrayList<>();
        try {
            List<String> addresses = new ArrayList<>();
            List<String> failures = new ArrayList<>();
            List<String> errors = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                MockDiscoveryServer server = answering(pki.serverContext(), "");
                servers.add(server);
                addresses.add(server.address());
                failures.add("coordinator " + server.address() + dropped);
                errors.add(eof);
            }

            pki.write(dir, pki.first);
            try (CoordinatorDiscoveryClient one = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, addresses.get(0)));
                 CoordinatorDiscoveryClient all = CoordinatorDiscoveryClient.fromConnectString(connectString(dir, String.join(",", addresses)))) {
                String allFailures = FAILED + String.join("; ", failures);
                String[] allErrors = errors.toArray(new String[0]);
                String healthWithUsableFiles = healthTextOf(assertUnavailable(
                        all.lookupFresh(60_000L), failed, "authority_unavailable", allFailures + NO_FALLBACK, allErrors));

                Files.delete(cert);
                assertHealthTextIsCut(
                        assertUnavailable(one.lookupFresh(60_000L), failed, "authority_unavailable", FAILED + failures.get(0) + note + NO_FALLBACK, eof),
                        FAILED + failures.get(0) + "; the TLS files on disk");
                Assert.assertEquals(healthWithUsableFiles, healthTextOf(assertUnavailable(
                        all.lookupFresh(60_000L), failed, "authority_unavailable", allFailures + note + NO_FALLBACK, allErrors)));
            }
        } finally {
            for (Closeable server : servers) {
                server.close();
            }
        }
    }

    @Test
    public void testUnusableTlsFilesWarnOnChangeAndAtMostEveryFiveSeconds() throws Exception {
        final RotationPki pki = new RotationPki();
        final Path dir = tmp.newFolder("tls-warnings").toPath();
        final String mismatch = "the private key in discovery_tls_key does not match the first certificate in discovery_tls_cert";
        final String missing = "failed to read discovery_tls_cert from '" + dir.resolve("client.pem") + "': " + dir.resolve("client.pem");
        final BlockingQueue<Boolean> connections = new LinkedBlockingQueue<>();
        final RecordingHandler handler = new RecordingHandler();
        final ManualClock clock = new ManualClock();
        pki.write(dir, pki.first);
        // The server closes each connection after its answer, so a watch keeps reconnecting.
        try (MockDiscoveryServer server = new MockDiscoveryServer(pki.serverContext(), true, session -> {
            handler.handle(session);
            connections.add(true);
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                CoordinatorDiscoveryConfig.fromConnectString(connectString(dir, server.port())), clock)) {
            TestUtils.LeakProneCode lookup = () -> {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(60_000L);
                Assert.assertTrue("got " + res, res.isActive());
            };
            assertWarnings(lookup);

            // The first failure, then the same reason until five seconds have passed.
            pki.second.writeKey(dir, "client.key");
            assertWarnings(lookup, mismatch);
            assertWarnings(lookup);
            clock.advance(5_000_000_000L - 1, TimeUnit.NANOSECONDS);
            assertWarnings(lookup);
            clock.advance(1, TimeUnit.NANOSECONDS);
            assertWarnings(lookup, mismatch);
            assertWarnings(lookup);

            // Another reason.
            Files.delete(dir.resolve("client.pem"));
            assertWarnings(lookup, missing);
            assertWarnings(lookup);

            // Usable files end the failure, also with the old content.
            pki.write(dir, pki.first);
            assertWarnings(lookup);
            Files.delete(dir.resolve("client.pem"));
            assertWarnings(lookup, missing);

            // A watch shares the limit with the lookups. Each capture covers the whole life of the watch, because its
            // thread logs until it is closed. The second connection from here on has read the files again.
            TestUtils.LeakProneCode watch = () -> {
                connections.clear();
                try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, new RecordingWatchListener())) {
                    Assert.assertNotNull(connections.poll(10, TimeUnit.SECONDS));
                    Assert.assertNotNull(connections.poll(10, TimeUnit.SECONDS));
                }
            };
            assertWarnings(watch);
            clock.advance(5, TimeUnit.SECONDS);
            assertWarnings(watch, missing);
            assertWarnings(lookup);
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
    public void testWatchLogsNoTextInPlaceOfACode() throws Exception {
        final String text = "Private-Text";
        final String snapshot = snapshotFrameJson("$ID", cursor(1L, 5L), noActiveProjectionMap("none"));
        final String hidden = "a text of 12 characters, not shown";
        final String[][] cases = {
                // error, frames of the coordinator
                {"expected kind='snapshot', got: " + hidden, snapshot.replace("\"snapshot\"", '"' + text + '"')},
                {"unknown PrimaryProjection outcome: " + hidden, snapshot.replace("\"no_active\"", '"' + text + '"')},
                {"unknown WatchFrame kind: " + hidden, snapshot, resnapshotFrameJson("none").replace("resnapshot_required", text)},
        };
        for (String[] row : cases) {
            CountDownLatch secondConnection = new CountDownLatch(2);
            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, session -> {
                secondConnection.countDown();
                String requestId = requestIdOf(session.readClientTextFrame());
                for (int i = 1; i < row.length; i++) {
                    session.sendText(row[i].replace("$ID", requestId));
                }
            }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()))) {
                List<ILoggingEvent> events = TestUtils.captureLog(CoordinatorDiscoveryClient.class, Level.DEBUG, () -> {
                    try (ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, new RecordingWatchListener())) {
                        Assert.assertTrue(secondConnection.await(10, TimeUnit.SECONDS));
                    }
                });
                Assert.assertEquals("managed discovery watch disconnected from wss://" + server.address()
                        + "/v1/discovery (san=coord-1.internal): " + row[0], events.get(0).getFormattedMessage());
            }
        }
    }

    @Test
    public void testWatchLeavesATricklingCoordinator() throws Exception {
        for (String step : new String[]{"handshake", "reply"}) {
            RecordingWatchListener listener = new RecordingWatchListener();
            try (TricklingCoordinator trickling = new TricklingCoordinator(step);
                 MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new RecordingHandler());
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(trickling.address(), healthy.address()));
                 ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener, 1L)) {
                // It has 2 s, and would trickle for more than ten minutes.
                Assert.assertEquals(step, "5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(30, TimeUnit.SECONDS));
                trickling.awaitTrickle();
            }
        }
    }

    /**
     * Its time does not start anew at a sign of life, unlike the share of a lookup.
     */
    @Test
    public void testWatchLimitCoversTheWholeAttach() throws Exception {
        final long[][] rows = {
                // the attach delay, the limit, how long the TLS handshake, the answer to the upgrade and the snapshot take
                {0L, 10_000L, 5_000L, 4_999L},
                {0L, 10_000L, 2_500L, 2_500L, 4_999L},
                {1L, 2_000L, 1_000L, 999L},
                {1L, 2_000L, 500L, 500L, 999L},
        };
        for (long[] row : rows) {
            for (boolean isSilent : new boolean[]{false, true}) {
                final long[] stepMillis = Arrays.copyOfRange(row, 2, row.length);
                if (isSilent) {
                    stepMillis[stepMillis.length - 1] = Long.MAX_VALUE;
                }
                final ManualClock clock = new ManualClock();
                final BlockingQueue<Long> connectNanos = new LinkedBlockingQueue<>();
                final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
                    connectNanos.add(clock.getAsLong());
                    return new SlowSslSocket(
                            (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose), clock, stepMillis);
                });
                RecordingWatchListener listener = new RecordingWatchListener();
                try (MockDiscoveryServer coordinator = new MockDiscoveryServer(serverMtlsContext, true, new RecordingHandler());
                     CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, coordinator.address()), clock);
                     ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener, row[0])) {
                    if (isSilent) {
                        Long first = connectNanos.poll(10, TimeUnit.SECONDS);
                        Long second = connectNanos.poll(10, TimeUnit.SECONDS);
                        Assert.assertNotNull(Arrays.toString(row), second);
                        Assert.assertEquals(Arrays.toString(row), row[1], TimeUnit.NANOSECONDS.toMillis(second - first));
                    } else {
                        Assert.assertEquals(Arrays.toString(row), "5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
                    }
                }
            }
        }
    }

    @Test
    public void testWatchMovesOnToTheNextCoordinator() throws Exception {
        RecordingWatchListener listener = new RecordingWatchListener();
        try (MockDiscoveryServer busy = replying(serverMtlsContext, unavailableReply("capacity_exhausted"));
             MockDiscoveryServer healthy = new MockDiscoveryServer(serverMtlsContext, true, new RecordingHandler());
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(busy.address(), healthy.address()));
             ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
            Assert.assertEquals("resnapshot capacity_exhausted", listener.events.poll(10, TimeUnit.SECONDS));
            Assert.assertEquals("5 ACTIVE wss://127.0.0.1:9443", listener.events.poll(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testUpgradeRefusedSetsShortSoTimeoutBeforeClosingSslSocket() throws Exception {
        final List<String> socketEvents = new CopyOnWriteArrayList<>();
        SSLContext recordingContext = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            final SSLSocket real = (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose);
            return new SlowSslSocket(real, new ManualClock()) {
                @Override
                public void setSoTimeout(int timeout) {
                    socketEvents.add("soTimeout:" + timeout);
                    super.setSoTimeout(timeout);
                    try {
                        real.setSoTimeout(timeout);
                    } catch (IOException ignored) {
                        // ignore
                    }
                }

                @Override
                public void close() throws IOException {
                    socketEvents.add("close");
                    super.close();
                }
            };
        });
        try (MockDiscoveryServer refusing = answering(serverMtlsContext, httpError(403, "not_authorized"));
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                     configOf(recordingContext, refusing.address()))) {
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
            Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res.outcome());
        }
        int shortTimeoutIdx = socketEvents.indexOf("soTimeout:1");
        int closeIdx = socketEvents.indexOf("close");
        Assert.assertTrue("UpgradeRefusedException on SSLSocket must call setSoTimeout(1) before close, got " + socketEvents,
                shortTimeoutIdx >= 0 && closeIdx > shortTimeoutIdx);
    }

    @Test
    public void testWatchOfAConnectLeavesASilentCoordinatorSooner() throws Exception {
        final BlockingQueue<Integer> timeouts = new LinkedBlockingQueue<>();
        SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) ->
                new FailingSslSocket(tcp, new SocketTimeoutException("Read timed out")) {
                    @Override
                    public void setSoTimeout(int timeout) {
                        timeouts.add(timeout);
                    }
                });
        // The attach delay and the time that each coordinator gets.
        for (long[] row : new long[][]{{0L, 10_000L}, {1L, 2_000L}}) {
            timeouts.clear();
            try (ListeningPort first = new ListeningPort();
                 ListeningPort second = new ListeningPort();
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                         configOf(context, first.address(), second.address()), new ManualClock());
                 ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, new RecordingWatchListener(), row[0])) {
                for (int i = 0; i < 2; i++) {
                    Integer timeout = timeouts.poll(10, TimeUnit.SECONDS);
                    Assert.assertNotNull("delay " + row[0], timeout);
                    Assert.assertEquals("delay " + row[0], row[1], timeout.longValue());
                }
            }
        }
    }

    /**
     * The snapshot arrives in the last millisecond of the attach, the next event an hour later.
     */
    @Test
    public void testWatchOnceAttachedHasNoDeadline() throws Exception {
        final ManualClock clock = new ManualClock();
        final CountDownLatch isAttached = new CountDownLatch(1);
        final AtomicReference<Socket> tcpSocket = new AtomicReference<>();
        final BlockingQueue<Long> indexes = new LinkedBlockingQueue<>();
        final BlockingQueue<Integer> socketTimeouts = new LinkedBlockingQueue<>();
        final Map<String, Object> projection = activeProjectionMap(bindingFor(NODE_A, 1L, 1L, 9443));
        final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            tcpSocket.set(tcp);
            return clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose);
        });
        final ManagedDiscoveryClient.WatchListener listener = new ManagedDiscoveryClient.WatchListener() {
            @Override
            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                try {
                    socketTimeouts.add(tcpSocket.get().getSoTimeout());
                } catch (SocketException e) {
                    throw new AssertionError(e);
                }
                indexes.add(cursor.index());
                if (cursor.index() == 5L) {
                    clock.advance(1, TimeUnit.HOURS);
                    isAttached.countDown();
                }
            }

            @Override
            public void onResnapshotRequired(String reason) {
                indexes.add(-1L);
            }

            @Override
            public void onViewStale(long silenceMillis) {
            }
        };
        try (MockDiscoveryServer coordinator = new MockDiscoveryServer(serverMtlsContext, true, session -> {
            String requestId = requestIdOf(session.readClientTextFrame());
            clock.advance(499, TimeUnit.MILLISECONDS);
            session.sendText(snapshotFrameJson(requestId, cursor(1L, 5L), projection));
            awaitQuietly(isAttached);
            session.sendText(eventFrameJson("stream", cursor(1L, 5L), cursor(1L, 6L), projection));
            // Until the client leaves.
            session.readClientTextFrame();
        }) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                // The client then waits for the snapshot with the socket timeout that it also uses for the events.
                clock.advance(9_500, TimeUnit.MILLISECONDS);
                super.writeRawUpgradeResponse(out, accept);
            }
        };
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, coordinator.address()), clock);
             ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
            Assert.assertEquals(Long.valueOf(5L), indexes.poll(10, TimeUnit.SECONDS));
            Assert.assertEquals(Long.valueOf(6L), indexes.poll(10, TimeUnit.SECONDS));
            Assert.assertEquals("the snapshot had 1 ms left", Integer.valueOf(1), socketTimeouts.poll());
            int eventTimeout = socketTimeouts.poll();
            Assert.assertTrue("the watch polls every " + eventTimeout + " ms", eventTimeout > 1);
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
    public void testWatchCloseWaitsForACallbackUnlessTheWatchIsDelayed() throws Exception {
        for (boolean isDelayed : new boolean[]{false, true}) {
            CountDownLatch inCallback = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean isCallbackDone = new AtomicBoolean();
            ManagedDiscoveryClient.WatchListener listener = new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    inCallback.countDown();
                    // close() interrupts the callback, which still takes a while.
                    awaitQuietly(new CountDownLatch(1));
                    Thread.interrupted();
                    try {
                        release.await(isDelayed ? 10_000L : 200L, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    isCallbackDone.set(true);
                }

                @Override
                public void onResnapshotRequired(String reason) {
                }
            };
            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new RecordingHandler());
                 CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()))) {
                ManagedDiscoveryClient.WatchHandle watch = isDelayed ? client.watch(null, listener, 1L) : client.watch(null, listener);
                Assert.assertTrue(inCallback.await(10, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                watch.close();
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertEquals(!isDelayed, isCallbackDone.get());
                Assert.assertTrue("close() took " + elapsedMs + " ms", !isDelayed || elapsedMs < 1_500L);
            } finally {
                release.countDown();
            }
        }

        // An interrupt that is pending when the watch closes belongs to the caller.
        try (ListeningPort coordinator = new ListeningPort();
             CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(coordinator.address()))) {
            for (long delay : new long[]{0L, 60_000L}) {
                ManagedDiscoveryClient.WatchHandle watch = client.watch(null, new RecordingWatchListener(), delay);
                Thread.currentThread().interrupt();
                try {
                    watch.close();
                } finally {
                    Assert.assertTrue("delay " + delay, Thread.interrupted());
                }
            }
        }
    }

    @Test
    public void testWatchDoesNotPassOnTextInPlaceOfACode() throws Exception {
        final String text = "Private-Text";
        final String active = "5 ACTIVE wss://127.0.0.1:9443";
        final String snapshot = snapshotFrameJson("$ID", cursor(1L, 5L), activeProjectionMap(bindingFor(NODE_A, 1L, 1L, 9443)));
        final Map<String, Object> bindingRefused = bindingRefusedProjectionMap(text);
        final String[][][] cases = {
                // frames of the coordinator, events of the listener
                {{resnapshotFrameJson(text)}, {"resnapshot malformed_code"}},
                {{wireErrorReplyJson("$ID", text)}, {"resnapshot malformed_code"}},
                {{unavailableReply(text)}, {"resnapshot malformed_code"}},
                {{snapshotFrameJson("$ID", cursor(1L, 5L), noActiveProjectionMap(text))}, {"5 NO_ACTIVE malformed_code"}},
                {{snapshotFrameJson("$ID", cursor(1L, 5L), bindingRefused)}, {"5 BINDING_REFUSED malformed_code"}},
                {{snapshot, resnapshotFrameJson(text)}, {active, "resnapshot malformed_code"}},
                {{snapshot, wireErrorReplyJson(null, text)}, {active, "resnapshot malformed_code"}},
                {{snapshot, resnapshotFrameJson("server_restart")}, {active, "resnapshot server_restart"}},
        };
        for (String[][] row : cases) {
            CountDownLatch release = new CountDownLatch(1);
            RecordingWatchListener listener = new RecordingWatchListener();
            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, session -> {
                String requestId = requestIdOf(session.readClientTextFrame());
                for (String frame : row[0]) {
                    session.sendText(frame.replace("$ID", requestId));
                }
                awaitQuietly(release);
            }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(server.address()));
                 ManagedDiscoveryClient.WatchHandle ignored = client.watch(null, listener)) {
                for (String event : row[1]) {
                    Assert.assertEquals(row[0][row[0].length - 1], event, listener.events.poll(10, TimeUnit.SECONDS));
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    public void testWatchDuplicateEventsFasterThanPollSliceStillFireOnViewStale() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, 9444);
        final ManualClock clock = new ManualClock();
        final AtomicLong pendingAdvanceMillis = new AtomicLong();
        final AtomicReference<Runnable> onAdvance = new AtomicReference<Runnable>();
        final CountDownLatch snapshotDelivered = new CountDownLatch(1);
        final CountDownLatch finalDelivered = new CountDownLatch(1);
        final CountDownLatch serverRelease = new CountDownLatch(1);
        final List<String> callbacks = new CopyOnWriteArrayList<String>();

        final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> new AdvancingOnReadSslSocket(
                (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose),
                clock,
                pendingAdvanceMillis,
                onAdvance
        ));

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqId = requestIdOf(session.readClientTextFrame());
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 2L), activeProjectionMap(bindingA)));
                awaitQuietly(snapshotDelivered);

                // Duplicate #1 at +15s (< 30s threshold): ignored without firing onViewStale.
                CountDownLatch dup1Read = new CountDownLatch(1);
                onAdvance.set(dup1Read::countDown);
                pendingAdvanceMillis.set(15_000L);
                session.sendText(eventFrameJson("stream-dup", cursor(1L, 1L), cursor(1L, 2L), activeProjectionMap(bindingA)));
                awaitQuietly(dup1Read);

                // Duplicate #2 at +30s (== threshold): must fire onViewStale immediately on IGNORED_DUPLICATE
                // before the subsequent duplicate and advancing event arrive (no pollSliceMs timeout).
                CountDownLatch dup2Read = new CountDownLatch(1);
                onAdvance.set(dup2Read::countDown);
                pendingAdvanceMillis.set(15_000L);
                session.sendText(eventFrameJson("stream-dup", cursor(1L, 1L), cursor(1L, 2L), activeProjectionMap(bindingA)));
                awaitQuietly(dup2Read);

                // Duplicate #3 at +35s: must not re-fire onViewStale.
                CountDownLatch dup3Read = new CountDownLatch(1);
                onAdvance.set(dup3Read::countDown);
                pendingAdvanceMillis.set(5_000L);
                session.sendText(eventFrameJson("stream-dup", cursor(1L, 1L), cursor(1L, 2L), activeProjectionMap(bindingA)));
                awaitQuietly(dup3Read);

                // Advancing event arrives immediately without waiting for pollSliceMs timeout; if
                // IGNORED_DUPLICATE did not call checkStaleness(), this resets lastActivityNanos and
                // onViewStale never fires.
                session.sendText(eventFrameJson("stream-dup", cursor(1L, 2L), cursor(1L, 3L), activeProjectionMap(bindingB)));
                awaitQuietly(serverRelease);
            }
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, server.address()), clock)) {
            ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    callbacks.add("projection:" + cursor.index());
                    if (cursor.index() == 2L) {
                        snapshotDelivered.countDown();
                    } else if (cursor.index() == 3L) {
                        finalDelivered.countDown();
                    }
                }

                @Override
                public void onResnapshotRequired(String reason) {
                    callbacks.add("resnapshot:" + reason);
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    callbacks.add("stale:" + silenceMillis);
                }
            });
            try {
                Assert.assertTrue("fresh committed event must be delivered after duplicates",
                        finalDelivered.await(5, TimeUnit.SECONDS));
                Assert.assertEquals("onViewStale must fire once on duplicate at threshold before advancing event",
                        Arrays.asList("projection:2", "stale:30000", "projection:3"), callbacks);
                Assert.assertFalse("isViewStale() must clear once a committed event arrives", handle.isViewStale());
            } finally {
                serverRelease.countDown();
                handle.close();
            }
        }

        // Also verify 0-arg checkStaleness() on WS PING reads nanoClock immediately without waiting for pollSliceMs.
        final ManualClock pingClock = new ManualClock();
        final AtomicLong pingAdvanceMillis = new AtomicLong();
        final CountDownLatch pingSnapDelivered = new CountDownLatch(1);
        final CountDownLatch pingAdvDelivered = new CountDownLatch(1);
        final CountDownLatch pingRelease = new CountDownLatch(1);
        final List<String> pingCallbacks = new CopyOnWriteArrayList<String>();
        final SSLContext pingContext = new ScriptedSslContext((tcp, host, port, autoClose) -> new AdvancingOnReadSslSocket(
                (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose),
                pingClock,
                pingAdvanceMillis,
                null
        ));

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqId = requestIdOf(session.readClientTextFrame());
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 1L), activeProjectionMap(bindingA)));
                awaitQuietly(pingSnapDelivered);
                pingAdvanceMillis.set(30_000L);
                session.sendPing("hb".getBytes(StandardCharsets.US_ASCII));
                if (session.tryReadClientPong(5_000)) {
                    session.sendText(eventFrameJson("stream-ping", cursor(1L, 1L), cursor(1L, 2L), activeProjectionMap(bindingB)));
                }
                awaitQuietly(pingRelease);
            }
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(pingContext, server.address()), pingClock)) {
            ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    pingCallbacks.add("projection:" + cursor.index());
                    if (cursor.index() == 1L) {
                        pingSnapDelivered.countDown();
                    } else if (cursor.index() == 2L) {
                        pingAdvDelivered.countDown();
                    }
                }

                @Override
                public void onResnapshotRequired(String reason) {
                    pingCallbacks.add("resnapshot:" + reason);
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    pingCallbacks.add("stale:" + silenceMillis);
                }
            });
            try {
                Assert.assertTrue("advancing event after PING must be delivered",
                        pingAdvDelivered.await(5, TimeUnit.SECONDS));
                Assert.assertEquals("PING at threshold must trigger onViewStale via nanoClock before next event",
                        Arrays.asList("projection:1", "stale:30000", "projection:2"), pingCallbacks);
                Assert.assertFalse(handle.isViewStale());
            } finally {
                pingRelease.countDown();
                handle.close();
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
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

    @Test
    public void testWatchStaleBeforeResnapshotEmitsOnViewStaleBeforeOnResnapshotRequired() throws Exception {
        final ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, 9443);
        final ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, 9444);

        // Cases where silence crosses staleThresholdMillis on a resnapshot-triggering frame directly on client.watch():
        // 0: broken previous_cursor (EventAction.RESNAPSHOT_REQUIRED -> stream_continuity_broken)
        // 1: conflicting duplicate event (onEvent throws ManagedProtocolException -> protocol_error)
        // 2: explicit resnapshot_required frame (watch_overflow)
        // 3: WebSocket CLOSE frame (stream_closed)
        // 4: onViewStale throws RuntimeException during stream_continuity_broken (must still deliver onResnapshotRequired & recover)
        // 5: onViewStale synchronously calls handle.close() (must suppress onResnapshotRequired after close)
        // 6: SharedDiscoveryHub end-to-end propagation on stream_continuity_broken and recovery
        // 7: handle.close() occurs right before checkStaleness() on IGNORED_DUPLICATE at threshold (must suppress onViewStale)
        // 8: graceful 1001 Going Away reconnect followed by conflicting duplicate snapshot at threshold (onSnapshot discard)
        final String[] expectedReasons = {
                "stream_continuity_broken",
                "protocol_error",
                "watch_overflow",
                "stream_closed",
                "stream_continuity_broken",
                null,
                "stream_continuity_broken",
                null,
                "protocol_error"
        };

        for (int scenario = 0; scenario < expectedReasons.length; scenario++) {
            final int currentScenario = scenario;
            final ManualClock clock = new ManualClock();
            final AtomicLong pendingAdvanceMillis = new AtomicLong();
            final AtomicReference<Runnable> onAdvance = new AtomicReference<Runnable>();
            final CountDownLatch snapshotDelivered = new CountDownLatch(1);
            final CountDownLatch handleReady = new CountDownLatch(1);
            final CountDownLatch finished = new CountDownLatch(1);
            final CountDownLatch serverRelease = new CountDownLatch(1);
            final AtomicInteger connCount = new AtomicInteger();
            final List<String> callbacks = new CopyOnWriteArrayList<String>();
            final AtomicReference<ManagedDiscoveryClient.WatchHandle> handleRef =
                    new AtomicReference<ManagedDiscoveryClient.WatchHandle>();
            final AtomicReference<Thread> watchThreadRef = new AtomicReference<Thread>();

            final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> new AdvancingOnReadSslSocket(
                    (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose),
                    clock,
                    pendingAdvanceMillis,
                    onAdvance
            ));

            try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
                @Override
                public void handle(ServerSession session) throws IOException {
                    int conn = connCount.incrementAndGet();
                    String reqId = requestIdOf(session.readClientTextFrame());
                    if (conn == 1) {
                        session.sendText(snapshotFrameJson(reqId, cursor(1L, 10L), activeProjectionMap(bindingA)));
                        awaitQuietly(snapshotDelivered);
                        awaitQuietly(handleReady);
                        if (currentScenario == 7) {
                            onAdvance.set(() -> {
                                watchThreadRef.set(Thread.currentThread());
                                handleRef.get().close();
                                finished.countDown();
                            });
                        }
                        if (currentScenario == 8) {
                            session.sendFrame(0x8, new byte[]{0x03, (byte) 0xE9});
                            return;
                        }
                        pendingAdvanceMillis.set(30_000L);
                        if (currentScenario == 0 || currentScenario == 4 || currentScenario == 5 || currentScenario == 6) {
                            session.sendText(eventFrameJson("stream-1", cursor(1L, 8L), cursor(1L, 12L), activeProjectionMap(bindingB)));
                        } else if (currentScenario == 1) {
                            session.sendText(eventFrameJson("stream-1", cursor(1L, 9L), cursor(1L, 10L), activeProjectionMap(bindingB)));
                        } else if (currentScenario == 2) {
                            session.sendText(resnapshotFrameJson("watch_overflow"));
                        } else if (currentScenario == 7) {
                            session.sendText(eventFrameJson("stream-1", cursor(1L, 9L), cursor(1L, 10L), activeProjectionMap(bindingA)));
                        } else {
                            session.sendFrame(0x8, new byte[]{0x03, (byte) 0xE8});
                        }
                        if (currentScenario == 5 || currentScenario == 7) {
                            awaitQuietly(serverRelease);
                        }
                    } else if (currentScenario == 8 && conn == 2) {
                        pendingAdvanceMillis.set(30_000L);
                        session.sendText(snapshotFrameJson(reqId, cursor(1L, 10L), activeProjectionMap(bindingB)));
                    } else {
                        session.sendText(snapshotFrameJson(reqId, cursor(1L, 12L), activeProjectionMap(bindingB)));
                        awaitQuietly(serverRelease);
                    }
                }
            }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, server.address()), clock)) {
                ManagedDiscoveryClient.WatchListener listener = new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        callbacks.add("projection:" + cursor.index());
                        if (cursor.index() == 10L) {
                            snapshotDelivered.countDown();
                        } else if (cursor.index() == 12L) {
                            finished.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        callbacks.add("resnapshot:" + reason);
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                        callbacks.add("stale:" + (silenceMillis >= 30_000L));
                        if (currentScenario == 4) {
                            throw new RuntimeException("simulated listener failure");
                        }
                        if (currentScenario == 5) {
                            watchThreadRef.set(Thread.currentThread());
                            handleRef.get().close();
                            finished.countDown();
                        }
                    }
                };
                if (currentScenario == 6) {
                    try (SharedDiscoveryHub hub = new SharedDiscoveryHub(client, false);
                         ManagedDiscoveryClient.WatchHandle ignored = hub.sharedClient().watch(null, listener)) {
                        handleReady.countDown();
                        Assert.assertTrue("scenario 6: SharedDiscoveryHub watch must recover after resnapshot",
                                finished.await(10, TimeUnit.SECONDS));
                        Assert.assertEquals(
                                "scenario 6: SharedDiscoveryHub must forward onViewStale strictly before onResnapshotRequired",
                                Arrays.asList("projection:10", "stale:true", "resnapshot:stream_continuity_broken", "projection:12"),
                                callbacks
                        );
                    } finally {
                        serverRelease.countDown();
                    }
                } else {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, listener);
                    handleRef.set(handle);
                    handleReady.countDown();
                    try {
                        Assert.assertTrue("scenario " + scenario + ": watch did not reach expected terminal state",
                                finished.await(10, TimeUnit.SECONDS));
                        if (currentScenario == 5 || currentScenario == 7) {
                            Thread watchThread = watchThreadRef.get();
                            Assert.assertNotNull(watchThread);
                            watchThread.join(5_000L);
                            Assert.assertFalse("watch thread must exit after self-close", watchThread.isAlive());
                            Assert.assertEquals(
                                    currentScenario == 5
                                            ? "scenario 5: closing watch inside onViewStale must suppress onResnapshotRequired"
                                            : "scenario 7: closing watch before checkStaleness must suppress onViewStale",
                                    currentScenario == 5
                                            ? Arrays.asList("projection:10", "stale:true")
                                            : Collections.singletonList("projection:10"),
                                    callbacks
                            );
                        } else {
                            Assert.assertEquals(
                                    "scenario " + scenario + ": onViewStale must fire once strictly before onResnapshotRequired",
                                    Arrays.asList("projection:10", "stale:true", "resnapshot:" + expectedReasons[scenario], "projection:12"),
                                    callbacks
                            );
                        }
                    } finally {
                        serverRelease.countDown();
                        handle.close();
                    }
                }
            }
        }

        // Verify a valid advancing event arriving right AT staleThresholdMillis does NOT fire spurious onViewStale.
        final ManualClock clockValid = new ManualClock();
        final AtomicLong validAdvanceMillis = new AtomicLong();
        final CountDownLatch snapValid = new CountDownLatch(1);
        final CountDownLatch validDelivered = new CountDownLatch(1);
        final CountDownLatch validRelease = new CountDownLatch(1);
        final List<String> validCallbacks = new CopyOnWriteArrayList<String>();
        final SSLContext validContext = new ScriptedSslContext((tcp, host, port, autoClose) -> new AdvancingOnReadSslSocket(
                (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose),
                clockValid,
                validAdvanceMillis,
                null
        ));

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String reqId = requestIdOf(session.readClientTextFrame());
                session.sendText(snapshotFrameJson(reqId, cursor(1L, 10L), activeProjectionMap(bindingA)));
                awaitQuietly(snapValid);
                validAdvanceMillis.set(30_000L);
                session.sendText(eventFrameJson("stream-valid", cursor(1L, 10L), cursor(1L, 11L), activeProjectionMap(bindingB)));
                awaitQuietly(validRelease);
            }
        }); CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(validContext, server.address()), clockValid)) {
            ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                @Override
                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    validCallbacks.add("projection:" + cursor.index());
                    if (cursor.index() == 10L) {
                        snapValid.countDown();
                    } else if (cursor.index() == 11L) {
                        validDelivered.countDown();
                    }
                }

                @Override
                public void onResnapshotRequired(String reason) {
                    validCallbacks.add("resnapshot:" + reason);
                }

                @Override
                public void onViewStale(long silenceMillis) {
                    validCallbacks.add("stale:" + silenceMillis);
                }
            });
            try {
                Assert.assertTrue(validDelivered.await(5, TimeUnit.SECONDS));
                Assert.assertEquals("valid event at threshold must not emit spurious onViewStale",
                        Arrays.asList("projection:10", "projection:11"), validCallbacks);
                Assert.assertFalse(handle.isViewStale());
            } finally {
                validRelease.countDown();
                handle.close();
            }
        }
    }

    /**
     * A peer that never stops sending would otherwise hold the lookup.
     */
    @Test
    public void testWhatArrivesAfterTheDeadlineIsNotRead() throws Exception {
        final ManualClock clock = new ManualClock();
        final List<Integer> reads = new ArrayList<>();
        final ExecutorService pool = Executors.newCachedThreadPool();
        try (ListeningPort peer = new ListeningPort()) {
            final SSLContext context = new ScriptedSslContext((tcpSocket, host, port, autoClose) -> new FailingSslSocket(tcpSocket, null) {
                @Override
                public void setSoTimeout(int timeout) throws SocketException {
                    tcpSocket.setSoTimeout(timeout);
                }

                @Override
                public void startHandshake() throws IOException {
                    try (Socket accepted = peer.socket.accept()) {
                        InputStream in = tcpSocket.getInputStream();
                        accepted.getOutputStream().write(new byte[4]);
                        awaitAvailable(in, 4);
                        clock.advance(60_000, TimeUnit.MILLISECONDS);
                        reads.add(in.read(new byte[2]));
                        accepted.getOutputStream().write(new byte[10]);
                        awaitAvailable(in, 12);
                        reads.add(in.read());
                        reads.add(in.read(new byte[10]));
                        reads.add(in.read(new byte[10]));
                        throw new IOException("read " + reads);
                    }
                }
            });
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, peer.address()), clock)) {
                assertUnavailable(pool.submit(() -> client.lookupFresh(60_000L)).get(20, TimeUnit.SECONDS),
                        QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "request_timeout",
                        FAILED + "coordinator " + peer.address() + " timed out: <jdk>" + NO_FALLBACK, "SocketTimeoutException");
            }
            // Two bytes, the value of the third and one more: the four that had arrived in time.
            Assert.assertEquals(Arrays.asList(2, 0, 1), reads);
        } finally {
            pool.shutdownNow();
        }
    }

    private static Map<String, Object> activeProjectionMap(ManagedBinding binding) {
        return snapshotActive(binding).toJsonMap();
    }

    private static Map<String, Object> bindingRefusedProjectionMap(String reason) {
        Map<String, Object> primary = new LinkedHashMap<String, Object>();
        primary.put("outcome", "binding_refused");
        primary.put("reason", reason);
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("primary", primary);
        m.put("servers", Collections.emptyList());
        return m;
    }

    private static DiscoverySnapshot snapshotActive(ManagedBinding binding) {
        DiscoveryServer primaryServer = new DiscoveryServer(
                binding.grant().owner().nodeId(),
                binding.grant().owner().generation(),
                binding.endpointRevision(),
                DiscoveryServerRole.PRIMARY,
                binding.qwpOrigin(),
                binding.tlsIdentity(),
                null,
                true
        );
        return new DiscoverySnapshot(PrimaryProjection.active(binding), Collections.singletonList(primaryServer));
    }

    private static DiscoverySnapshot snapshotNoActive(String reason) {
        return new DiscoverySnapshot(PrimaryProjection.noActive(reason), Collections.<DiscoveryServer>emptyList());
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

    /**
     * A coordinator that answers every upgrade request with {@code upgradeResponse} and disconnects.
     */
    private static MockDiscoveryServer answering(SSLContext sslContext, String upgradeResponse) throws IOException {
        return new MockDiscoveryServer(sslContext, true, null) {
            @Override
            protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
                out.write(upgradeResponse.getBytes(StandardCharsets.US_ASCII));
                out.flush();
            }
        };
    }

    private static void assertFixtureCursor(ManagedCursor cursor, long index) {
        Assert.assertEquals("11111111-1111-4111-8111-111111111111", cursor.authorityId());
        Assert.assertEquals("44444444-4444-4444-8444-444444444444", cursor.databaseId());
        Assert.assertEquals(1L, cursor.term());
        Assert.assertEquals(1L, cursor.leaderId());
        Assert.assertEquals(index, cursor.index());
    }

    /**
     * Asserts that {@code health()} cuts the message of {@code e}, but only after {@code expectedStart}.
     */
    private static void assertHealthTextIsCut(QwpManagedDiscoveryUnavailableException e, String expectedStart) {
        String text = healthTextOf(e);
        Assert.assertTrue(text, text.startsWith(expectedStart));
        Assert.assertEquals(e.getMessage().substring(0, 253) + "...", text);
    }

    /**
     * @param rows the arguments of {@link #lookupInOrder}. The leader is in time when its last step takes 1 ms less, and
     *             too late when it takes all of it. Then a refusal decides the lookup, if there was one.
     */
    private static void assertLeaderShares(Object[][] rows) throws Exception {
        // The lookups spend most of their time waiting for a follower to close and in the pauses before they ask again.
        final ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            final List<Future<ManagedDiscoveryClient.LookupResult>> results = new ArrayList<>();
            for (Object[] row : rows) {
                for (long early = 1L; early >= 0L; early--) {
                    final long[] stepMillis = new long[row.length - 1];
                    for (int i = 0; i < stepMillis.length; i++) {
                        stepMillis[i] = (Long) row[i + 1];
                    }
                    stepMillis[stepMillis.length - 1] -= early;
                    results.add(pool.submit(() -> lookupInOrder((String) row[0], stepMillis)));
                }
            }
            for (int i = 0; i < rows.length; i++) {
                ManagedDiscoveryClient.LookupResult inTime = results.get(2 * i).get(60, TimeUnit.SECONDS);
                Assert.assertTrue(Arrays.toString(rows[i]) + " in time: " + inTime, inTime.isActive());
                ManagedDiscoveryClient.LookupResult late = results.get(2 * i + 1).get(60, TimeUnit.SECONDS);
                boolean isRefusing = ((String) rows[i][0]).indexOf('R') >= 0;
                Assert.assertTrue(Arrays.toString(rows[i]) + " too late: " + late, isRefusing ? late.isRefused() : late.isUnavailable());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Runs a lookup against {@code server} alone. {@code {}} in {@code expectedMessage} stands for its address.
     */
    private static void assertLookupFails(
            MockDiscoveryServer server,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) throws IOException {
        assertLookupFails(server, System::nanoTime, reason, code, expectedMessage, errors);
    }

    private static void assertLookupFails(
            MockDiscoveryServer server,
            LongSupplier clock,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) throws IOException {
        try (MockDiscoveryServer ignored = server) {
            assertLookupFails(configOf(server.address()), clock, reason, code, expectedMessage.replace("{}", server.address()), errors);
        }
    }

    private static QwpManagedDiscoveryUnavailableException assertLookupFails(
            CoordinatorDiscoveryConfig config,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) {
        return assertLookupFails(config, System::nanoTime, reason, code, expectedMessage, errors);
    }

    private static QwpManagedDiscoveryUnavailableException assertLookupFails(
            CoordinatorDiscoveryConfig config,
            LongSupplier clock,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) {
        return assertLookupFails(config, clock, Socket::connect, reason, code, expectedMessage, errors);
    }

    private static QwpManagedDiscoveryUnavailableException assertLookupFails(
            CoordinatorDiscoveryConfig config,
            LongSupplier clock,
            CoordinatorDiscoveryClient.SocketConnector socketConnector,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) {
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                config, clock, InetAddress::getAllByName, socketConnector)) {
            return assertUnavailable(client.lookupFresh(60_000L), reason, code, expectedMessage, errors);
        }
    }

    /**
     * @param expectedMessage the whole message; each {@code <jdk>} stands for the JDK's own text in the next of the
     *                        {@code errors} that has one, because it differs between JDKs and platforms
     * @param errors          the cause and then everything suppressed on it, as {@link #nameOf(Throwable)} names them
     */
    private static QwpManagedDiscoveryUnavailableException assertUnavailable(
            ManagedDiscoveryClient.LookupResult lookup,
            QwpManagedDiscoveryUnavailableException.Reason reason,
            String code,
            String expectedMessage,
            String... errors
    ) {
        try {
            new ManagedConnectFencer().beginConnect(lookup);
        } catch (QwpManagedDiscoveryUnavailableException e) {
            List<String> actualErrors = new ArrayList<>();
            String expected = expectedMessage;
            if (e.getCause() != null) {
                List<Throwable> all = new ArrayList<>();
                all.add(e.getCause());
                all.addAll(Arrays.asList(e.getCause().getSuppressed()));
                for (Throwable t : all) {
                    String name = nameOf(t);
                    actualErrors.add(name);
                    if (!"UpgradeRefusedException".equals(name)) {
                        String jdkText = String.valueOf((t.getCause() != null ? t.getCause() : t).getMessage());
                        expected = expected.replaceFirst("<jdk>", Matcher.quoteReplacement(jdkText));
                    }
                }
            }
            Assert.assertEquals(expected, e.getMessage());
            Assert.assertEquals(e.getMessage(), Arrays.asList(errors), actualErrors);
            Assert.assertEquals(e.getMessage(), reason, e.getReason());
            Assert.assertEquals(e.getMessage(), code, e.getCode());
            Assert.assertEquals(e.getMessage(), reason == QwpManagedDiscoveryUnavailableException.Reason.REFUSED, e.isRefused());
            ConnectionHealth.FailureClass failureClass;
            if (reason == QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY) {
                failureClass = ConnectionHealth.FailureClass.ROLE_REJECTED;
            } else if (reason != QwpManagedDiscoveryUnavailableException.Reason.REFUSED) {
                failureClass = ConnectionHealth.FailureClass.TRANSPORT;
            } else if ("not_authorized".equals(code) || "unauthenticated".equals(code)) {
                failureClass = ConnectionHealth.FailureClass.AUTH_REJECTED;
            } else if ("authority_mismatch".equals(code)) {
                failureClass = ConnectionHealth.FailureClass.ROLE_REJECTED;
            } else {
                failureClass = ConnectionHealth.FailureClass.OTHER;
            }
            Assert.assertEquals(e.getMessage(), failureClass, QwpConnectionHealthTracker.classify(e, 1_000L).getFailureClass());
            return e;
        }
        Assert.fail("lookup must not authorize a connect: " + lookup);
        return null;
    }

    private static void assertWarnings(TestUtils.LeakProneCode code, String... reasons) throws Exception {
        List<String> expected = new ArrayList<>();
        for (String reason : reasons) {
            expected.add("managed discovery cannot use the TLS files on disk, keeping the last good set: " + reason);
        }
        Assert.assertEquals(expected, TestUtils.captureWarnings(CoordinatorDiscoveryClient.class, code));
    }

    private static void awaitAvailable(InputStream in, int bytes) throws IOException {
        try {
            while (in.available() < bytes) {
                Thread.sleep(1L);
            }
        } catch (InterruptedException e) {
            throw new IOException(e);
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Waits until {@code lookup} pauses. It waits for an answer in the socket instead, where a thread is runnable.
     */
    private static void awaitPause(Thread lookup) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (lookup.getState() != Thread.State.TIMED_WAITING) {
            Assert.assertTrue("the lookup does not pause: " + lookup.getState(), lookup.isAlive() && System.nanoTime() < deadline);
            Thread.sleep(1L);
        }
    }

    private static CoordinatorDiscoveryConfig configOf(String... addresses) {
        return configOf(clientMtlsContext, addresses);
    }

    private static CoordinatorDiscoveryConfig configOf(SSLContext sslContext, String... addresses) {
        CoordinatorDiscoveryConfig.Builder builder = CoordinatorDiscoveryConfig.builder(SCOPE, sslContext)
                .expectedDatabaseId(DATABASE_ID)
                .clientIdentity("ingest-client-1");
        for (String address : addresses) {
            builder.addEndpoint("wss://" + address + "/v1/discovery", "coord-1.internal");
        }
        return builder.build();
    }

    private static String connectString(Path dir, int port) {
        return connectString(dir, "127.0.0.1:" + port);
    }

    private static String connectString(Path dir, String addresses) {
        return "wss::discovery=" + addresses + ";discovery_cluster=prod;discovery_authority=" + AUTHORITY_ID
                + ";discovery_tls_roots=" + dir.resolve("ca.pem")
                + ";discovery_tls_cert=" + dir.resolve("client.pem")
                + ";discovery_tls_key=" + dir.resolve("client.key") + ";";
    }

    private static String half(String text) {
        return text.substring(0, text.length() / 2);
    }

    /**
     * What {@code health()} shows for a failed connect.
     */
    private static String healthTextOf(QwpManagedDiscoveryUnavailableException e) {
        return QwpConnectionHealthTracker.classify(e, 1_000L).getMessage();
    }

    private static String httpError(int status, String code) {
        String body = wireErrorReplyJson(null, code);
        return "HTTP/1.1 " + status + " X\r\nContent-Length: " + body.length() + "\r\n\r\n" + body;
    }

    private static String httpStatus(int status) {
        return "HTTP/1.1 " + status + " X\r\nContent-Length: 0\r\n\r\n";
    }

    private static String lookupAndGetPresented(CoordinatorDiscoveryClient client, RecordingHandler handler) {
        int before = handler.presented.size();
        ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
        Assert.assertTrue("got " + res, res.isActive());
        Assert.assertEquals(before + 1, handler.presented.size());
        return handler.presented.get(before);
    }

    /**
     * One lookup of 60 s on a manual clock. Only the leader and the coordinators that go silent take time.
     *
     * @param order        see {@link #testLookupShareOfTheLeaderInEveryOrder()}
     * @param leaderMillis see {@link SlowSslSocket}; with more than three steps a ping and a pong precede the reply
     */
    private static ManagedDiscoveryClient.LookupResult lookupInOrder(String order, long... leaderMillis) throws Exception {
        final String busy = httpStatus(429);
        final String follower = unavailableReply("authority_unavailable");
        final String leader = lookupReplyJson("$ID", "active", cursor(1L, 5L), bindingFor(NODE_A, 1L, 1L, 9443), "none");
        final ManualClock clock = new ManualClock();
        final Map<Integer, Integer> asks = new HashMap<>();
        final Map<Integer, Character> kinds = new HashMap<>();
        final SSLContext context = new ScriptedSslContext((tcp, host, port, autoClose) -> {
            SSLSocket socket = (SSLSocket) clientMtlsContext.getSocketFactory().createSocket(tcp, host, port, autoClose);
            final int ask = asks.merge(port, 1, Integer::sum);
            switch (kinds.get(port)) {
                case 'E':
                case 'U':
                    return new SlowSslSocket(socket, clock, 10_000L, 10_000L, Long.MAX_VALUE);
                case 'H':
                    return ask == 1 ? socket : new SlowSslSocket(socket, clock, Long.MAX_VALUE);
                case 'L':
                    return new SlowSslSocket(socket, clock, leaderMillis);
                case 'Q':
                    return ask == 1 ? socket : new SlowSslSocket(socket, clock, leaderMillis);
                case 'S':
                    return new SlowSslSocket(socket, clock, Long.MAX_VALUE);
                case 'T':
                    return new SlowSslSocket(socket, clock, 10_000L, Long.MAX_VALUE);
                default:
                    return socket;
            }
        });
        final List<Closeable> coordinators = new ArrayList<>();
        final String[] addresses = new String[order.length()];
        try {
            for (int i = 0; i < addresses.length; i++) {
                final char kind = order.charAt(i);
                if (kind == 'S') {
                    ListeningPort silent = new ListeningPort();
                    coordinators.add(silent);
                    addresses[i] = silent.address();
                    kinds.put(silent.port(), kind);
                } else {
                    final String[] answers = kind == 'L' ? new String[]{leader}
                            : kind == 'Q' ? new String[]{busy, leader}
                            : kind == 'B' || kind == 'H' ? new String[]{busy, busy, follower}
                            : kind == 'E' ? new String[]{"HTTP/1.1 503 X\r\nContent-Length: 5\r\n\r\n"}
                            : kind == 'R' ? new String[]{httpStatus(403)}
                            : new String[]{follower};
                    ScriptedCoordinator coordinator = new ScriptedCoordinator(serverMtlsContext, answers) {
                        @Override
                        protected void handle(ServerSession session) throws IOException {
                            if (leaderMillis.length > 3) {
                                session.sendPing(new byte[0]);
                                session.sendFrame(0xA, new byte[0]);
                            }
                            super.handle(session);
                        }
                    };
                    coordinators.add(coordinator);
                    addresses[i] = coordinator.address();
                    kinds.put(coordinator.port(), kind);
                }
            }
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(configOf(context, addresses), clock)) {
                return client.lookupFresh(60_000L);
            }
        } finally {
            for (Closeable coordinator : coordinators) {
                coordinator.close();
            }
        }
    }

    /**
     * The class of {@code t}, for a failed connection with the class of the JDK's error behind it.
     */
    private static String nameOf(Throwable t) {
        String name = t.getClass().getSimpleName();
        if (!"ConnectFailedException".equals(name)) {
            return name;
        }
        Throwable jdkError = t.getCause();
        // Only some JDKs wrap it.
        if (jdkError instanceof SSLException && jdkError.getCause() instanceof SocketException) {
            jdkError = jdkError.getCause();
        }
        return name + " <- " + jdkError.getClass().getSimpleName();
    }

    /**
     * A coordinator that upgrades the connection and answers with {@code reply}, in which {@code $ID} stands for the
     * client's request id, or disconnects when that is {@code null}.
     */
    private static MockDiscoveryServer replying(SSLContext sslContext, String reply) throws IOException {
        return new MockDiscoveryServer(sslContext, true, session -> {
            String requestId = requestIdOf(session.readClientTextFrame());
            if (reply != null) {
                session.sendText(reply.replace("$ID", requestId));
            }
        });
    }

    private static String requestIdOf(String request) {
        Matcher m = REQUEST_ID.matcher(request);
        Assert.assertTrue(request, m.find());
        return m.group(1);
    }

    /**
     * A coordinator that gives the busy {@code answer} every time. One lookup asks it twice, because the time on
     * {@code clock} is over when it asks again.
     */
    private static ScriptedCoordinator stayingBusy(SSLContext sslContext, ManualClock clock, String answer) throws IOException {
        return new ScriptedCoordinator(sslContext, answer) {
            @Override
            protected void beforeAnswer(int ask, boolean isUpgraded) {
                if (ask % 2 == 0) {
                    clock.advance(1, TimeUnit.HOURS);
                }
            }
        };
    }

    /**
     * The reply without a primary, which every healthy follower gives too when the reason is authority_unavailable.
     */
    private static String unavailableReply(String reason) {
        return lookupReplyJson("$ID", "unavailable", null, null, reason);
    }

    private static void assertUpgradeStatusOutcome(
            final int status,
            final String errorCode,
            ManagedDiscoveryClient.LookupResult.Outcome expectedOutcome,
            String expectedErrorCode
    ) throws Exception {
        final AtomicInteger connections = new AtomicInteger();
        final ManualClock clock = new ManualClock();
        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, null) {
            @Override
            protected void beforeHandshake(SSLSocket sock) {
                // Only a busy coordinator is asked again. HTTP 400 triggers one pre-Wave-U fallback
                // attempt without ?caps=planned_upgrade before failing closed on the bare 400.
                int failThreshold = status == 400 ? 3 : 2;
                if (connections.incrementAndGet() == failThreshold) {
                    clock.advance(1, TimeUnit.HOURS);
                }
            }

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
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(singleEndpointConfig(server.port(), "coord-1.internal", 5_000L), clock)) {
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
        return buildSslContext("TLS", keyStoreFile, trustStoreFile);
    }

    private static SSLContext buildSslContext(String protocol, File keyStoreFile, File trustStoreFile) throws Exception {
        KeyStore ts = KeyStore.getInstance("PKCS12");
        try (FileInputStream fis = new FileInputStream(trustStoreFile)) {
            ts.load(fis, PASS);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        return buildSslContext(protocol, keyStoreFile, tmf.getTrustManagers());
    }

    private static SSLContext buildSslContext(String protocol, File keyStoreFile, TrustManager... trustManagers) throws Exception {
        KeyManagerFactory kmf = null;
        if (keyStoreFile != null) {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (FileInputStream fis = new FileInputStream(keyStoreFile)) {
                ks.load(fis, PASS);
            }
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASS);
        }
        SSLContext ctx = SSLContext.getInstance(protocol);
        ctx.init(kmf == null ? null : kmf.getKeyManagers(), trustManagers, new SecureRandom());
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
        m.put("cursor", cursor == null ? null : cursor.toJsonMap());
        m.put("format", "mc/1");
        if ("active".equals(outcome)) {
            m.put("outcome", "ok");
            m.put("projection", binding == null ? null : activeProjectionMap(binding));
            m.put("reason", "none");
        } else if ("no_active".equals(outcome)) {
            m.put("outcome", "ok");
            m.put("projection", noActiveProjectionMap(reason));
            m.put("reason", "none");
        } else {
            m.put("outcome", outcome);
            m.put("projection", null);
            m.put("reason", reason);
        }
        m.put("request_id", requestId);
        return StrictMc1Json.encodeCanonical(m);
    }

    private static Map<String, Object> noActiveProjectionMap(String reason) {
        Map<String, Object> primary = new LinkedHashMap<String, Object>();
        primary.put("outcome", "no_active");
        primary.put("reason", reason);
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("primary", primary);
        m.put("servers", Collections.emptyList());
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

    private static Set<Thread> watchThreads() {
        Set<Thread> threads = new HashSet<>();
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if ("qdb-managed-discovery-watch".equals(thread.getName())) {
                threads.add(thread);
            }
        }
        return threads;
    }

    /**
     * Advances {@code clock} on the reader thread only after a real socket read returns bytes,
     * so {@link SocketTimeoutException} poll slices never observe an armed advance early.
     */
    private static final class AdvancingOnReadSslSocket extends FailingSslSocket {
        private final ManualClock clock;
        private final AtomicReference<Runnable> onAdvance;
        private final AtomicLong pendingAdvanceMillis;
        private final SSLSocket socket;

        private AdvancingOnReadSslSocket(
                SSLSocket socket,
                ManualClock clock,
                AtomicLong pendingAdvanceMillis,
                AtomicReference<Runnable> onAdvance
        ) {
            super(socket, new SocketTimeoutException("Read timed out"));
            this.socket = socket;
            this.clock = clock;
            this.pendingAdvanceMillis = pendingAdvanceMillis;
            this.onAdvance = onAdvance;
        }

        @Override
        public InputStream getInputStream() throws IOException {
            final InputStream in = socket.getInputStream();
            return new InputStream() {
                @Override
                public int read() throws IOException {
                    int b = in.read();
                    if (b >= 0) {
                        consumeAdvance();
                    }
                    return b;
                }

                @Override
                public int read(byte[] dst, int off, int len) throws IOException {
                    int n = in.read(dst, off, len);
                    if (n > 0) {
                        consumeAdvance();
                    }
                    return n;
                }
            };
        }

        @Override
        public OutputStream getOutputStream() throws IOException {
            return socket.getOutputStream();
        }

        @Override
        public SSLSession getSession() {
            return socket.getSession();
        }

        @Override
        public void setSoTimeout(int timeout) throws SocketException {
            socket.setSoTimeout(timeout);
        }

        @Override
        public void startHandshake() throws IOException {
            socket.startHandshake();
        }

        private void consumeAdvance() {
            long ms = pendingAdvanceMillis.getAndSet(0L);
            if (ms > 0L) {
                clock.advance(ms, TimeUnit.MILLISECONDS);
                Runnable hook = onAdvance != null ? onAdvance.getAndSet(null) : null;
                if (hook != null) {
                    hook.run();
                }
            }
        }
    }

    /**
     * Reads the client's first TLS record, answers with raw bytes and closes the connection, with a TCP reset if
     * {@code isReset}.
     */
    private static final class BrokenHandshakeServer implements Closeable {
        private final Thread acceptThread;
        private final ServerSocket serverSocket = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));

        private BrokenHandshakeServer(byte[] answer, boolean isReset) throws IOException {
            acceptThread = new Thread(() -> {
                while (!serverSocket.isClosed()) {
                    try (Socket s = serverSocket.accept()) {
                        s.setSoTimeout(10_000);
                        DataInputStream in = new DataInputStream(s.getInputStream());
                        // Unread bytes would turn the clean close into a reset.
                        in.readFully(new byte[3]);
                        in.readFully(new byte[in.readUnsignedShort()]);
                        s.getOutputStream().write(answer);
                        if (isReset) {
                            s.setSoLinger(true, 0);
                        }
                    } catch (IOException ignored) {
                        // the client went away, or the test is over
                    }
                }
            }, "broken-handshake-server");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            try {
                acceptThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private String address() {
            return "127.0.0.1:" + serverSocket.getLocalPort();
        }
    }

    /**
     * Upgrades with the headers the coordinator sends (write_ws_upgrade_response in managed-ingress/src/http.rs)
     * plus {@code extraHeaders}.
     */
    private static final class CoordinatorUpgradeServer extends MockDiscoveryServer {
        private final String extraHeaders;

        private CoordinatorUpgradeServer(String extraHeaders, ServerHandler handler) throws IOException {
            super(serverMtlsContext, true, handler);
            this.extraHeaders = extraHeaders;
        }

        @Override
        protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
            String resp = "HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n"
                    + extraHeaders
                    + "Cache-Control: no-store\r\n\r\n";
            out.write(resp.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }
    }

    /**
     * Throws the given error from {@link #startHandshake()}.
     */
    private static class FailingSslSocket extends SSLSocket {
        private final Runnable beforeError;
        private final IOException error;
        private final Socket tcp;

        private FailingSslSocket(Socket tcp, IOException error) {
            this(tcp, error, () -> {
            });
        }

        private FailingSslSocket(Socket tcp, IOException error, Runnable beforeError) {
            this.tcp = tcp;
            this.error = error;
            this.beforeError = beforeError;
        }

        @Override
        public void addHandshakeCompletedListener(HandshakeCompletedListener listener) {
        }

        @Override
        public void close() throws IOException {
            tcp.close();
        }

        @Override
        public boolean getEnableSessionCreation() {
            return true;
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getEnabledProtocols() {
            return new String[0];
        }

        @Override
        public boolean getNeedClientAuth() {
            return false;
        }

        @Override
        public SSLSession getSession() {
            return null;
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getSupportedProtocols() {
            return new String[0];
        }

        @Override
        public boolean getUseClientMode() {
            return true;
        }

        @Override
        public boolean getWantClientAuth() {
            return false;
        }

        @Override
        public void removeHandshakeCompletedListener(HandshakeCompletedListener listener) {
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {
        }

        @Override
        public void setNeedClientAuth(boolean need) {
        }

        @Override
        public void setUseClientMode(boolean mode) {
        }

        @Override
        public void setWantClientAuth(boolean want) {
        }

        @Override
        public void startHandshake() throws IOException {
            beforeError.run();
            throw error;
        }
    }

    /**
     * A coordinator that accepts connections and does nothing else.
     */
    private static final class ListeningPort implements Closeable {
        private final ServerSocket socket;

        private ListeningPort() throws IOException {
            this("127.0.0.1");
        }

        private ListeningPort(String ip) throws IOException {
            socket = new ServerSocket(0, 16, InetAddress.getByName(ip));
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        private String address() {
            return "127.0.0.1:" + port();
        }

        private int port() {
            return socket.getLocalPort();
        }
    }

    /**
     * Stands still until a test advances it. It starts where {@code long} overflows, as {@link System#nanoTime()} may.
     */
    private static final class ManualClock implements LongSupplier {
        private final AtomicLong nanos = new AtomicLong(Long.MAX_VALUE);

        @Override
        public long getAsLong() {
            return nanos.get();
        }

        private void advance(long duration, TimeUnit unit) {
            nanos.addAndGet(unit.toNanos(duration));
        }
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

        protected String address() {
            return "127.0.0.1:" + port();
        }

        protected int port() {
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

        protected void handle(ServerSession session) throws IOException {
            if (handler != null) {
                handler.handle(session);
            }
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
                handle(new ServerSession(sock, in, out, headers, peerDn));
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

    /**
     * Answers every lookup and watch with the same primary and records what each connection presented.
     */
    private static final class RecordingHandler implements ServerHandler {
        private final List<String> presented = new CopyOnWriteArrayList<String>();
        private final List<Long> sessionCreationTimes = new CopyOnWriteArrayList<Long>();

        @Override
        public void handle(ServerSession session) throws IOException {
            String request = session.readClientTextFrame();
            sessionCreationTimes.add(session.socket.getSession().getCreationTime());
            presented.add(session.peerClientDn + ' ' + session.headers.get("x-questdb-identity"));
            ManagedBinding binding = bindingFor(NODE_A, 1L, 1L, 9443);
            session.sendText(request.contains("resume_after")
                    ? snapshotFrameJson(requestIdOf(request), cursor(1L, 5L), activeProjectionMap(binding))
                    : lookupReplyJson(requestIdOf(request), "active", cursor(1L, 5L), binding, "none"));
        }
    }

    private static final class RecordingWatchListener implements ManagedDiscoveryClient.WatchListener {
        private final BlockingQueue<String> events = new LinkedBlockingQueue<String>();

        @Override
        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            PrimaryProjection primary = snapshot.primary();
            events.add(cursor.index() + " " + primary.kind() + ' '
                    + (primary.binding() != null ? primary.binding().qwpOrigin() : primary.reason()));
        }

        @Override
        public void onResnapshotRequired(String reason) {
            events.add("resnapshot " + reason);
        }
    }

    /**
     * One CA for both sides, a coordinator certificate and three client certificates to rotate between.
     */
    private static final class RotationPki {
        private final CertAndKey ca = ManagedTestPki.createCa("rotation-ca");
        private final CertAndKey first = client("cert-1", "sender.test");
        private final CertAndKey otherIdentity = client("cert-3", "Other.test");
        private final CertAndKey second = client("cert-2", "sender.test");
        private final CertAndKey server = ManagedTestPki.issueLeaf(ca, "coord", null, null, new String[]{"127.0.0.1"});

        private RotationPki() throws GeneralSecurityException {
        }

        private CertAndKey client(String commonName, String dnsSan) throws GeneralSecurityException {
            return ManagedTestPki.issueLeaf(ca, commonName, new String[]{dnsSan}, null, null);
        }

        private SSLContext serverContext() throws Exception {
            return TestC5DiscoveryServer.buildServerSslContext(server, ca);
        }

        private void write(Path dir, CertAndKey client) throws IOException {
            ca.writeCert(dir, "ca.pem");
            client.writeCert(dir, "client.pem");
            client.writeKey(dir, "client.key");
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

    /**
     * Gives one lookup after the other the next of the {@code answers} and then the last one again. An answer is an
     * HTTP response instead of the upgrade, or a reply as for {@link #replying}.
     */
    private static class ScriptedCoordinator extends MockDiscoveryServer {
        private final String[] answers;
        private final AtomicInteger asks = new AtomicInteger();

        private ScriptedCoordinator(SSLContext sslContext, String... answers) throws IOException {
            super(sslContext, true, null);
            this.answers = answers;
        }

        private String answer() {
            return answers[Math.min(asks.get(), answers.length) - 1];
        }

        /**
         * @param ask        counts from 1
         * @param isUpgraded whether the answer is a reply to the request, not to the upgrade
         */
        protected void beforeAnswer(int ask, boolean isUpgraded) {
        }

        @Override
        protected void handle(ServerSession session) throws IOException {
            if (!answer().startsWith("HTTP/")) {
                String requestId = requestIdOf(session.readClientTextFrame());
                beforeAnswer(asks.get(), true);
                session.sendText(answer().replace("$ID", requestId));
            }
        }

        @Override
        protected void writeRawUpgradeResponse(OutputStream out, String accept) throws IOException {
            asks.incrementAndGet();
            if (answer().startsWith("HTTP/")) {
                beforeAnswer(asks.get(), false);
                out.write(answer().getBytes(StandardCharsets.US_ASCII));
                out.flush();
            } else {
                super.writeRawUpgradeResponse(out, accept);
            }
        }
    }

    /**
     * Hands out the sockets of {@code source}, so that a test decides what happens on the client's side.
     */
    private static final class ScriptedSslContext extends SSLContext {
        private ScriptedSslContext(SocketSource source) throws GeneralSecurityException {
            super(new ScriptedProvider.ScriptedSslContextSpi(new ScriptedSslSocketFactory(source)), SSLContext.getDefault().getProvider(), "TLS");
        }
    }

    private static final class ScriptedSslSocketFactory extends SSLSocketFactory {
        private final SocketSource source;

        private ScriptedSslSocketFactory(SocketSource source) {
            this.source = source;
        }

        @Override
        public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws IOException {
            return source.createSocket(s, host, port, autoClose);
        }

        @Override
        public Socket createSocket(String host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String[] getDefaultCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return new String[0];
        }
    }

    /**
     * Each step takes {@code stepMillis} on {@code clock} before {@code socket} does it for real: first the TLS handshake,
     * then one read after the other. A step that takes at least the socket timeout uses it up and times out. Further reads
     * take no time. The server must send what one read returns in one write.
     */
    private static class SlowSslSocket extends FailingSslSocket {
        private final ManualClock clock;
        private final SSLSocket socket;
        private final long[] stepMillis;
        private int soTimeout;
        private int step;

        private SlowSslSocket(SSLSocket socket, ManualClock clock, long... stepMillis) {
            super(socket, new SocketTimeoutException("Read timed out"));
            this.socket = socket;
            this.clock = clock;
            this.stepMillis = stepMillis.clone();
        }

        @Override
        public InputStream getInputStream() throws IOException {
            final InputStream in = socket.getInputStream();
            return new InputStream() {
                @Override
                public int read() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int read(byte[] dst, int off, int len) throws IOException {
                    takeTime();
                    return in.read(dst, off, len);
                }
            };
        }

        @Override
        public OutputStream getOutputStream() throws IOException {
            return socket.getOutputStream();
        }

        @Override
        public SSLSession getSession() {
            return socket.getSession();
        }

        @Override
        public void setSoTimeout(int timeout) {
            soTimeout = timeout;
        }

        @Override
        public void startHandshake() throws IOException {
            takeTime();
            socket.startHandshake();
        }

        private void takeTime() throws IOException {
            if (step == stepMillis.length) {
                return;
            }
            if (stepMillis[step] >= soTimeout) {
                clock.advance(soTimeout, TimeUnit.MILLISECONDS);
                stepMillis[step] -= soTimeout;
                throw new SocketTimeoutException("Read timed out");
            }
            clock.advance(stepMillis[step++], TimeUnit.MILLISECONDS);
        }
    }

    private interface SocketSource {
        Socket createSocket(Socket tcp, String host, int port, boolean autoClose) throws IOException;
    }

    /**
     * A coordinator that goes through a lookup or an attach up to {@code step} and answers that one with a single byte every
     * 50 ms. They belong to a TLS record of 16 KiB, so the answer takes longer than any test.
     */
    private static final class TricklingCoordinator implements Closeable {
        private static final String[] STEPS = {"handshake", "upgrade", "error body", "reply"};
        private final Thread acceptThread;
        private final ServerSocket serverSocket = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
        private final String step;
        // After some bytes the client waits for the next one in the socket, and not on its way there.
        private final CountDownLatch trickles = new CountDownLatch(5);

        private TricklingCoordinator(String step) throws IOException {
            this.step = step;
            acceptThread = new Thread(() -> {
                while (!serverSocket.isClosed()) {
                    try (Socket tcp = serverSocket.accept()) {
                        serve(tcp);
                    } catch (InterruptedException e) {
                        return;
                    } catch (IOException ignored) {
                        // the client went away, or the test is over
                    }
                }
            }, "trickling-coordinator");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            acceptThread.interrupt();
            try {
                acceptThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private String address() {
            return "127.0.0.1:" + serverSocket.getLocalPort();
        }

        private void awaitTrickle() throws InterruptedException {
            Assert.assertTrue(step + ": the coordinator does not trickle", trickles.await(10, TimeUnit.SECONDS));
        }

        private void serve(Socket tcp) throws IOException, InterruptedException {
            tcp.setTcpNoDelay(true);
            tcp.setSoTimeout(10_000);
            final boolean isHandshake = "handshake".equals(step);
            if (!isHandshake) {
                SSLSocket tls = (SSLSocket) serverMtlsContext.getSocketFactory().createSocket(tcp, "127.0.0.1", tcp.getPort(), false);
                tls.setUseClientMode(false);
                tls.setNeedClientAuth(true);
                tls.startHandshake();
                String key = MockDiscoveryServer.readUpgradeHeaders(tls.getInputStream()).get("sec-websocket-key");
                if ("error body".equals(step)) {
                    tls.getOutputStream().write("HTTP/1.1 503 X\r\nContent-Length: 100\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                } else if ("reply".equals(step)) {
                    String response = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                            + "Sec-WebSocket-Accept: " + MockDiscoveryServer.computeAccept(key) + "\r\n\r\n";
                    tls.getOutputStream().write(response.getBytes(StandardCharsets.US_ASCII));
                }
            }
            // The client can tell that the record is forged only once it is complete. The TLS socket above has written
            // everything, session tickets included, on this thread.
            OutputStream out = tcp.getOutputStream();
            out.write(new byte[]{(byte) (isHandshake ? 0x16 : 0x17), 0x03, 0x03, 0x40, 0x00});
            for (int i = 0; i < 16_384; i++) {
                out.write(0);
                trickles.countDown();
                Thread.sleep(50L);
            }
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
