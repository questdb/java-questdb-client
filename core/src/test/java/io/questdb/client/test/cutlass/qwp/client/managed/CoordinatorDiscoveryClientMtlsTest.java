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

import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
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
import java.util.Collections;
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

        // 3. Server cert signed by CA with SANs: DNS:localhost, DNS:coord-1.internal, IP:127.0.0.1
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
                "-ext", "SAN=dns:localhost,dns:coord-1.internal,ip:127.0.0.1",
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
    public void testConcurrentLookupFreshAndWatchReaders() throws Exception {
        final AtomicReference<ManagedBinding> currentBinding = new AtomicReference<ManagedBinding>(bindingFor(NODE_A, 1L, 1L, 9001));
        final AtomicReference<ManagedCursor> currentCursor = new AtomicReference<ManagedCursor>(cursor(1L, 10L));
        final List<WatchClientConn> watchConns = new CopyOnWriteArrayList<WatchClientConn>();

        try (MockDiscoveryServer server = new MockDiscoveryServer(serverMtlsContext, true, new ServerHandler() {
            @Override
            public void handle(ServerSession session) throws IOException {
                String text = session.readClientTextFrame();
                Map<String, Object> req = StrictMc1Json.parseObject(text.getBytes(StandardCharsets.UTF_8), 16384);
                String reqId = (String) req.get("request_id");
                @SuppressWarnings("unchecked")
                Map<String, Object> payload = (Map<String, Object>) req.get("payload");
                if (payload.containsKey("resume_after")) {
                    ManagedCursor snapCursor = currentCursor.get();
                    ManagedBinding snapBinding = currentBinding.get();
                    session.sendText(snapshotFrameJson(reqId, snapCursor, activeProjectionMap(snapBinding)));
                    WatchClientConn wc = new WatchClientConn(session);
                    watchConns.add(wc);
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
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16384);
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
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16384);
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
                    .maxHttpHeaderBytes(16384)
                    .maxFrameBytes(65536)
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
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16384);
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
        assertUpgradeStatusOutcome(401, "unauthenticated", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "unauthenticated");
        assertUpgradeStatusOutcome(403, "not_authorized", ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "not_authorized");
        assertUpgradeStatusOutcome(302, null, ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, "not_authorized");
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
                    .maxHttpHeaderBytes(16384)
                    .maxFrameBytes(65536)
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
                Map<String, Object> req = StrictMc1Json.parseObject(reqText.getBytes(StandardCharsets.UTF_8), 16384);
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
                Map<String, Object> req = StrictMc1Json.parseObject(text.getBytes(StandardCharsets.UTF_8), 16384);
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

    private static Map<String, Object> activeProjectionMap(ManagedBinding binding) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("binding", binding.toJsonMap());
        m.put("outcome", "active");
        return m;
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
                Assert.assertEquals(expectedErrorCode, result.errorCode());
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
                .maxHttpHeaderBytes(16384)
                .maxFrameBytes(65536)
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

        private void serveClient(SSLSocket sock) {
            try {
                sock.setSoTimeout(5_000);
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
            int len = payload.length;
            ByteArrayOutputStream outBuf = new ByteArrayOutputStream(len + 10);
            outBuf.write(0x80 | (opcode & 0x0F));
            if (len <= 125) {
                outBuf.write(len);
            } else if (len <= 65535) {
                outBuf.write(126);
                outBuf.write((len >> 8) & 0xFF);
                outBuf.write(len & 0xFF);
            } else {
                outBuf.write(127);
                for (int shift = 56; shift >= 0; shift -= 8) {
                    outBuf.write((int) ((((long) len) >> shift) & 0xFF));
                }
            }
            outBuf.write(payload);
            out.write(outBuf.toByteArray());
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
