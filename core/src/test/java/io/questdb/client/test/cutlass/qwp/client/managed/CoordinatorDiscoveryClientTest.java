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
import io.questdb.client.Query;
import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorWatchStateMachine;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive TLS 1.3 integration tests for Wave M2 ({@code M2-CLIENT-QWP-JAVA}):
 * <ul>
 *   <li>Single-LB {@code 503 AuthorityUnavailable} + {@code retry_after_ms} retry on fresh TCP connections
 *       in both one-way TLS 1.3 ({@code open}) and {@code mtls} modes</li>
 *   <li>Single-LB retry on {@code 429}, HTTP {@code Retry-After}, WS error/unavailable replies,
 *       WS Close {@code 1001}, pre-response EOF, and TCP reset ({@code SO_LINGER=0}) with bounded IO retry cap</li>
 *   <li>Immediate fail-closed (zero retries) on {@code 400}/{@code 401}/{@code 403}/{@code 409}/{@code 413}/
 *       {@code 415}/{@code 422}, HTTP 3xx redirect, {@code 503 persistence_uncertain}, untrusted CA,
 *       SAN mismatch, {@code ConnectStep.DIAL}/{@code ConnectStep.TLS} resets, authority mismatch,
 *       WS Close {@code 1000}/{@code 1008}/empty, and invalid {@code retry_after_ms}</li>
 *   <li>Multi-IP DNS resolution via {@link InetAddress#getAllByName(String)} / {@link CoordinatorDiscoveryClient.HostResolver}:
 *       IPv6-&gt;IPv4 and IPv4-&gt;IPv6 failover, verified deduplication, flat bounded suppressed error chain,
 *       SNI/SAN preservation, watch multi-IP failover, and abort mid-walk with zero map/socket leaks</li>
 *   <li>Multi-endpoint {@code retry_after_ms} isolation (a large hint on one endpoint never starves a peer
 *       whose reply has {@code retry_after_ms == null})</li>
 *   <li>Graceful WS Close {@code 1001 Going Away} &amp; {@code ResnapshotRequired} transparent reconnect through
 *       a single LB: monotonic cursor preservation, regression rejection, {@code CoordinatorWatchStateMachine}
 *       resnapshot gate preservation, staleness enforcement under sustained attach-phase {@code 1001},
 *       watch {@code retry_after_ms} clamping (5s cap) &amp; exponential backoff floor against {@code 0}/{@code 1} churn,
 *       and end-to-end {@link QuestDB} sender + query pool continuity preserving {@code X-QWP-Managed-Binding}
 *       and {@code STATUS_DURABLE_ACK}</li>
 * </ul>
 */
public class CoordinatorDiscoveryClientTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String AUTH_ID_OTHER = "99999999-9999-4999-8999-999999999999";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String LB_HOST = "coord.prod.internal";
    private static final String NODE_P1 = "10000000-0000-4000-8000-000000000001";
    private static final String NODE_P2 = "10000000-0000-4000-8000-000000000002";
    private static final String NODE_R1 = "20000000-0000-4000-8000-000000000001";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testSingleLb503WithRetryAfterMsThen101TopologyOpenAndMtls() throws Exception {
        Path dir = tmp.newFolder("single-lb-503").toPath();
        CertAndKey ca = ManagedTestPki.createCa("lb-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "qwp-client", new String[]{"writer-1.prod.internal"}, null, null);
        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = clientCert.writeCert(dir, "client.pem");
        Path keyPath = clientCert.writeKey(dir, "client.key");

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoveryServer srvP1 = primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true);
        final DiscoveryServer srvR1 = replica(NODE_R1, 1L, 1L, 9444, "r1.internal", "us-east-1a", true);
        final DiscoverySnapshot expectedSnapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Arrays.asList(srvP1, srvR1)
        );
        final ManagedCursor expectedCursor = cursor(AUTH_ID, 7L);

        for (final boolean useMtls : new boolean[]{false, true}) {
            final AtomicInteger attempts = new AtomicInteger();
            final long[] attemptNanos = new long[2];
            final Set<Integer> clientRemotePorts = Collections.newSetFromMap(new ConcurrentHashMap<Integer, Boolean>());
            final AtomicReference<String> seenIdentity = new AtomicReference<String>();

            SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, useMtls ? ca : null);
            try (MockLbServer lb = new MockLbServer(serverCtx, useMtls, InetAddress.getByName("127.0.0.1"), conn -> {
                int attempt = attempts.incrementAndGet();
                if (attempt <= 2) {
                    attemptNanos[attempt - 1] = System.nanoTime();
                }
                clientRemotePorts.add(Integer.valueOf(conn.socket.getPort()));
                Map<String, String> headers = conn.readUpgradeRequest();
                seenIdentity.set(headers.get("x-questdb-identity"));
                if (attempt == 1) {
                    conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(150L));
                    return;
                }
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqJson = conn.readClientTextFrame();
                String reqId = extractRequestId(reqJson);
                conn.sendTextFrame(lookupOkJson(reqId, expectedCursor, expectedSnapshot));
            })) {
                String connectStr = "wss::discovery=" + LB_HOST + ":" + lb.port()
                        + ";discovery_tls_roots=" + caPath
                        + (useMtls
                        ? ";discovery_tls_cert=" + certPath + ";discovery_tls_key=" + keyPath
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_ID + ";"
                        : ";");
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(connectStr);
                CoordinatorDiscoveryClient.HostResolver resolver = host -> {
                    Assert.assertEquals(LB_HOST, host);
                    return new InetAddress[]{InetAddress.getByName("127.0.0.1")};
                };
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, resolver)) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertTrue("useMtls=" + useMtls + " got " + res, res.isOk());
                    Assert.assertTrue(res.isActive());
                    Assert.assertEquals(expectedCursor, res.cursor());
                    Assert.assertEquals(binding, res.binding());
                    Assert.assertEquals(2, res.snapshot().servers().size());
                    Assert.assertEquals(AUTH_ID, client.pinnedAuthorityId());
                    Assert.assertEquals(2, attempts.get());
                    Assert.assertEquals("retry must open a fresh TCP connection", 2, clientRemotePorts.size());
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(attemptNanos[1] - attemptNanos[0]);
                    Assert.assertTrue("expected elapsed >= 130ms honoring retry_after_ms=150, got " + elapsedMs + "ms",
                            elapsedMs >= 130L);
                    if (useMtls) {
                        Assert.assertEquals("writer-1.prod.internal", seenIdentity.get());
                    } else {
                        Assert.assertNull(seenIdentity.get());
                    }
                }
            }
        }
    }

    @Test
    public void testSingleLbRetriesHttp429RetryAfterHeaderWsErrors1001EofAndTcpReset() throws Exception {
        Path dir = tmp.newFolder("single-lb-retries").toPath();
        CertAndKey ca = ManagedTestPki.createCa("lb-retry-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot snapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor cur = cursor(AUTH_ID, 3L);

        // 1. HTTP 429 with JSON retry_after_ms=150 (clearly above default 25..74ms backoff)
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 130L, conn -> {
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(429, "Too Many Requests", "rate_limited", Long.valueOf(150L));
        });

        // 2. HTTP 503 with HTTP Retry-After: 1 header (no JSON body)
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 850L, conn -> {
            conn.readUpgradeRequest();
            conn.sendRawHttp("HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n");
        });

        // 3. Bare HTTP 503 with empty body
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            conn.readUpgradeRequest();
            conn.sendRawHttp("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
        });

        // 4. WS DiscoveryLookupReply(unavailable, authority_unavailable)
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(lookupUnavailableJson(reqId, "authority_unavailable"));
        });

        // 5. WS WireErrorReply(authority_unavailable, retry_after_ms=150)
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 130L, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(wireErrorJson(reqId, "authority_unavailable", Long.valueOf(150L)));
        });

        // 6. WS Close 1001 Going Away before lookup reply (verify FIN, MASK, and exact echoed close code 1001)
        final AtomicBoolean closeEchoed1001 = new AtomicBoolean();
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            conn.readClientTextFrame();
            conn.sendCloseFrame(1001);
            if (conn.tryReadClientCloseFrameWithCode(1_000, 1001)) {
                closeEchoed1001.set(true);
            }
        });
        Assert.assertTrue("client must echo RFC 6455 masked close frame with status 1001", closeEchoed1001.get());

        // 7. Pre-response EOF immediately after TLS handshake before HTTP headers
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            conn.readUpgradeRequest();
        });

        // 8. Post-101 pre-reply EOF after client sends lookup frame
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            conn.readClientTextFrame();
        });

        // 9. TCP RST (SO_LINGER=0) after HTTP upgrade request
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            conn.readUpgradeRequest();
            conn.socket.setSoLinger(true, 0);
        });

        // 10. Persistent pre-response EOF is bounded by the single-LB IO retry cap (4 total attempts, fast fail!)
        final AtomicInteger eofAttempts = new AtomicInteger();
        try (MockLbServer persistentEof = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            eofAttempts.incrementAndGet();
            conn.readUpgradeRequest();
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + persistentEof.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                long start = System.nanoTime();
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(30_000L);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Assert.assertTrue("got " + res, res.isUnavailable());
                Assert.assertEquals("bounded single-LB IO retries should stop after 4 attempts", 4, eofAttempts.get());
                Assert.assertTrue("persistent EOF must fail promptly without spinning for 30s, took " + elapsedMs + "ms",
                        elapsedMs < 3_000L);
            }
        }

        // 11. Repeated single-LB 503 with retry_after_ms=1 engages lookup backoff floor (no spin churn).
        final AtomicInteger tinyHintAttempts = new AtomicInteger();
        try (MockLbServer tinyHintLb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            tinyHintAttempts.incrementAndGet();
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(1L));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + tinyHintLb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(800L);
                Assert.assertTrue(res.isQuorumUnavailable());
                Assert.assertTrue("lookup backoff floor must cap repeated retry_after_ms=1 attempts (expected 3..10, got "
                                + tinyHintAttempts.get() + ")",
                        tinyHintAttempts.get() >= 3 && tinyHintAttempts.get() <= 10);
            }
        }
    }

    @Test
    public void testSingleLbRetryAfterExceedingDeadlineAndMultiThreadAbortIsolation() throws Exception {
        Path dir = tmp.newFolder("single-lb-deadline").toPath();
        CertAndKey ca = ManagedTestPki.createCa("lb-deadline-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        // 1. retry_after_ms=60000 exceeding 2000ms lookup deadline -> fails promptly after 1 attempt without sleeping.
        final AtomicInteger hugeHintAsks = new AtomicInteger();
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            hugeHintAsks.incrementAndGet();
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(60_000L));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                long start = System.nanoTime();
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Assert.assertTrue(res.isQuorumUnavailable());
                Assert.assertEquals(1, hugeHintAsks.get());
                Assert.assertTrue("must not sleep when retry_after_ms exceeds deadline, took " + elapsedMs + "ms", elapsedMs < 1_000L);
            }
        }

        // 2. retry_after_ms=0 retries promptly and succeeds on conn 2.
        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot snapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor cur = cursor(AUTH_ID, 2L);
        assertSingleLbTransientRecovers(caPath, serverCtx, cur, snapshot, 0L, conn -> {
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(0L));
        });

        // 3. Multi-thread abortInFlightLookup(threadA) isolation during pause:
        //    threadA sleeps on retry_after_ms=10_000, threadB sleeps on retry_after_ms=120 ->
        //    aborting threadA wakes ONLY threadA promptly while threadB retries and succeeds!
        final AtomicInteger reqCounter = new AtomicInteger();
        final CountDownLatch bothEnteredPause = new CountDownLatch(2);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            int n = reqCounter.incrementAndGet();
            if (n <= 2) {
                // Distinguish threads by first two requests: we abort threadA after both complete attempt 1.
                // Give a 10s hint to the first request and 150ms to the second, or give 200ms to threadB via separate server?
                // Use 150ms on attempt 2 and 10_000ms on attempt 1; whichever thread got 10_000ms is aborted!
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable",
                        Long.valueOf(n == 1 ? 10_000L : 150L));
                bothEnteredPause.countDown();
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (final CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                final CountDownLatch threadASentFirst = new CountDownLatch(1);
                final AtomicReference<ManagedDiscoveryClient.LookupResult> resA = new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                final AtomicReference<ManagedDiscoveryClient.LookupResult> resB = new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                final AtomicReference<Throwable> workerErr = new AtomicReference<Throwable>();

                Thread threadA = new Thread(() -> {
                    try {
                        resA.set(client.lookupFresh(20_000L));
                    } catch (Throwable t) {
                        workerErr.compareAndSet(null, t);
                    }
                }, "lookup-thread-a");
                threadA.setDaemon(true);
                threadA.start();

                // Wait until threadA has completed attempt 1 and entered TIMED_WAITING in awaitPause.
                long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (reqCounter.get() < 1 || threadA.getState() != Thread.State.TIMED_WAITING) {
                    if (System.nanoTime() > waitDeadline) {
                        Assert.fail("threadA did not enter awaitPause in time; state=" + threadA.getState());
                    }
                    Thread.sleep(5L);
                }
                threadASentFirst.countDown();

                Thread threadB = new Thread(() -> {
                    try {
                        Assert.assertTrue(threadASentFirst.await(5, TimeUnit.SECONDS));
                        resB.set(client.lookupFresh(5_000L));
                    } catch (Throwable t) {
                        workerErr.compareAndSet(null, t);
                    }
                }, "lookup-thread-b");
                threadB.setDaemon(true);
                threadB.start();

                Assert.assertTrue("both threads should finish attempt 1", bothEnteredPause.await(5, TimeUnit.SECONDS));
                long abortStart = System.nanoTime();
                client.abortInFlightLookup(threadA);
                threadA.join(5_000L);
                long abortElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - abortStart);
                threadB.join(5_000L);

                if (workerErr.get() != null) {
                    Assert.fail("unexpected worker error: " + workerErr.get());
                }
                Assert.assertNotNull(resA.get());
                Assert.assertTrue("threadA must fail unavailable after abort", resA.get().isUnavailable());
                Assert.assertTrue("aborting threadA must wake pause promptly, took " + abortElapsedMs + "ms", abortElapsedMs < 1_000L);
                Assert.assertNotNull(resB.get());
                Assert.assertTrue("threadB on same shared client must NOT be disturbed and must succeed, got " + resB.get(),
                        resB.get().isActive());
            }
        }

        // 4. client.close() wakes lookup during retry_after_ms pause and returns reason="client_closed".
        final CountDownLatch enteredClosePause = new CountDownLatch(1);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(10_000L));
            enteredClosePause.countDown();
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            final CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"));
            try {
                final AtomicReference<ManagedDiscoveryClient.LookupResult> closeRes = new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                Thread lookupThread = new Thread(() -> closeRes.set(client.lookupFresh(20_000L)), "close-pause-lookup");
                lookupThread.setDaemon(true);
                lookupThread.start();
                Assert.assertTrue(enteredClosePause.await(5, TimeUnit.SECONDS));
                long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (lookupThread.getState() != Thread.State.TIMED_WAITING) {
                    if (System.nanoTime() > waitDeadline) {
                        Assert.fail("lookupThread did not enter TIMED_WAITING");
                    }
                    Thread.sleep(5L);
                }
                long closeStart = System.nanoTime();
                client.close();
                lookupThread.join(5_000L);
                long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStart);
                Assert.assertNotNull(closeRes.get());
                Assert.assertEquals("client_closed", closeRes.get().reason());
                Assert.assertTrue("close() must end pause promptly, took " + closeElapsedMs + "ms", closeElapsedMs < 1_000L);
            } finally {
                client.close();
            }
        }
    }

    @Test
    public void testMultiEndpointLargeRetryAfterDoesNotStarvePeerWithNullRetryAfter() throws Exception {
        Path dir = tmp.newFolder("multi-ep-retry-after").toPath();
        CertAndKey ca = ManagedTestPki.createCa("multi-ep-ca");
        CertAndKey cert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(cert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot snapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor cur = cursor(AUTH_ID, 4L);

        final AtomicInteger ep0Asks = new AtomicInteger();
        final AtomicInteger ep1Asks = new AtomicInteger();
        try (MockLbServer ep0 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            ep0Asks.incrementAndGet();
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(429, "Too Many Requests", "capacity_exhausted", Long.valueOf(10_000L));
        }); MockLbServer ep1 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int attempt = ep1Asks.incrementAndGet();
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (attempt == 1) {
                conn.sendTextFrame(lookupUnavailableJson(reqId, "capacity_exhausted"));
            } else {
                conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=127.0.0.1:" + ep0.port() + ",127.0.0.1:" + ep1.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                Assert.assertTrue("endpoint 0 large retry_after_ms must not starve unhinted endpoint 1, got " + res,
                        res.isActive());
                Assert.assertEquals(binding, res.binding());
                Assert.assertEquals(2, ep1Asks.get());
            }
        }

        // Case 2: Both retryable endpoints supply non-null retry_after_ms (ep0=10_000ms, ep1=150ms) ->
        // minRetryAfterMillis MUST pick the smaller hint (150ms), NOT the larger one (10_000ms).
        final AtomicInteger ep2Asks = new AtomicInteger();
        final AtomicInteger ep3Asks = new AtomicInteger();
        try (MockLbServer ep2 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            ep2Asks.incrementAndGet();
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(429, "Too Many Requests", "capacity_exhausted", Long.valueOf(10_000L));
        }); MockLbServer ep3 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int attempt = ep3Asks.incrementAndGet();
            Map<String, String> headers = conn.readUpgradeRequest();
            if (attempt == 1) {
                conn.sendHttpJsonError(429, "Too Many Requests", "capacity_exhausted", Long.valueOf(150L));
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=127.0.0.1:" + ep2.port() + ",127.0.0.1:" + ep3.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                long start = System.nanoTime();
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                Assert.assertTrue("minRetryAfterMillis must pick 150ms over 10000ms, got " + res, res.isActive());
                Assert.assertEquals(2, ep3Asks.get());
                Assert.assertTrue("expected >= 130ms honoring min hint 150ms, got " + elapsedMs + "ms", elapsedMs >= 130L);
            }
        }
    }

    @Test
    public void testAbortDuringDialDoesNotLeakActiveLookupSockets() throws Exception {
        Path dir = tmp.newFolder("dial-abort-leak").toPath();
        CertAndKey ca = ManagedTestPki.createCa("abort-leak-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");
        final int closedPort = 8443;
        CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                "wss::discovery=127.0.0.1:" + closedPort + ";discovery_tls_roots=" + caPath + ";"
        );

        final AtomicReference<CoordinatorDiscoveryClient> clientRef = new AtomicReference<CoordinatorDiscoveryClient>();
        final AtomicReference<Thread> workerRef = new AtomicReference<Thread>();
        final AtomicInteger clockCalls = new AtomicInteger();
        final AtomicBoolean abortTriggered = new AtomicBoolean();
        final AtomicInteger unexpectedDialCalls = new AtomicInteger();
        CoordinatorDiscoveryClient.SocketConnector forbidDialConnector = (socket, endpoint, timeoutMs) -> {
            unexpectedDialCalls.incrementAndGet();
            throw new ConnectException("unexpected dial after abort");
        };
        // Trigger abortInFlightLookup right when dialResolvedAddresses reads remainingMillis (after top-of-loop abort check,
        // before activeLookupSockets.add / activeLookupSocketsByThread.put / post-put abort check).
        CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, () -> {
            long now = System.nanoTime();
            int call = clockCalls.incrementAndGet();
            if (call >= 5 && abortTriggered.compareAndSet(false, true)) {
                CoordinatorDiscoveryClient c = clientRef.get();
                Thread w = workerRef.get();
                if (c != null && w != null) {
                    c.abortInFlightLookup(w);
                }
            }
            return now;
        }, host -> new InetAddress[]{InetAddress.getByName("127.0.0.1")}, forbidDialConnector);
        clientRef.set(client);
        try {
            for (int iter = 0; iter < 3; iter++) {
                clockCalls.set(0);
                abortTriggered.set(false);
                final AtomicReference<ManagedDiscoveryClient.LookupResult> resRef = new AtomicReference<ManagedDiscoveryClient.LookupResult>();
                Thread worker = new Thread(() -> resRef.set(client.lookupFresh(5_000L)), "dial-abort-worker-" + iter);
                workerRef.set(worker);
                worker.start();
                worker.join(5_000L);
                Assert.assertFalse("abort worker thread must finish", worker.isAlive());
                Assert.assertTrue("abort hook must have fired in dial window", abortTriggered.get());
                Assert.assertEquals("post-registration abort must prevent socketConnector.connect", 0, unexpectedDialCalls.get());
                Assert.assertNotNull(resRef.get());
                Assert.assertTrue(resRef.get().isUnavailable());
                Assert.assertNotNull(resRef.get().failure());
                Assert.assertTrue("expected post-registration dial abort message, got: " + resRef.get().failure(),
                        resRef.get().failure().contains("lookup aborted"));
            }
            assertActiveLookupTrackingEmpty(client);
        } finally {
            client.close();
        }
    }

    @Test
    public void testSingleLbImmediateFailClosedZeroRetryOnAuthRedirectTlsSanDialAndProtocolErrors() throws Exception {
        Path dir = tmp.newFolder("single-lb-fail-closed").toPath();
        CertAndKey ca = ManagedTestPki.createCa("lb-fc-ca");
        CertAndKey rogueCa = ManagedTestPki.createCa("rogue-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        CertAndKey wrongSanCert = ManagedTestPki.issueLeaf(ca, "wrong-san", new String[]{"other.prod.internal"}, null, null);
        CertAndKey rogueCert = ManagedTestPki.issueLeaf(rogueCa, "rogue-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext validCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        // 1. Definitive HTTP refusal statuses (401, 403, 409, 413, 415, 422): ZERO retry!
        //    HTTP 400 triggers one pre-Wave-U fallback attempt without ?caps=planned_upgrade,
        //    then fails closed with REFUSED and zero further retries (2 attempts total).
        int[] refusalStatuses = {401, 403, 409, 413, 415, 422};
        String[] refusalCodes = {"unauthenticated", "not_authorized", "authority_mismatch", "invalid_message", "invalid_message", "invalid_message"};
        for (int i = 0; i < refusalStatuses.length; i++) {
            final int status = refusalStatuses[i];
            final String expectedCode = refusalCodes[i];
            ManagedDiscoveryClient.LookupResult res = runSingleAttemptCheck(caPath, validCtx, conn -> {
                conn.readUpgradeRequest();
                conn.sendHttpJsonError(status, "Refused", expectedCode, Long.valueOf(50L));
            });
            Assert.assertEquals("status " + status, ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res.outcome());
            Assert.assertEquals("status " + status, expectedCode, res.errorCode());
        }
        final List<String> targets400 = new CopyOnWriteArrayList<String>();
        try (MockLbServer lb400 = new MockLbServer(validCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            conn.readUpgradeRequest();
            targets400.add(conn.requestTarget());
            conn.sendHttpJsonError(400, "Bad Request", "invalid_message", Long.valueOf(50L));
        })) {
            CoordinatorDiscoveryConfig cfg400 = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb400.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg400, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult res400 = client.lookupFresh(5_000L);
                Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, res400.outcome());
                Assert.assertEquals("invalid_message", res400.errorCode());
                Assert.assertEquals("persistent 400 must attempt ?caps=planned_upgrade once then bare /v1/discovery once",
                        Arrays.asList("/v1/discovery?caps=planned_upgrade", "/v1/discovery"), targets400);
                Assert.assertEquals(2, lb400.acceptedCount());
                assertActiveLookupTrackingEmpty(client);
            }
        }

        // 2. HTTP 302 redirect: REFUSED, ZERO retry!
        ManagedDiscoveryClient.LookupResult redir = runSingleAttemptCheck(caPath, validCtx, conn -> {
            conn.readUpgradeRequest();
            conn.sendRawHttp("HTTP/1.1 302 Found\r\nLocation: wss://evil.test:9093/v1/discovery\r\nContent-Length: 0\r\n\r\n");
        });
        Assert.assertEquals(ManagedDiscoveryClient.LookupResult.Outcome.REFUSED, redir.outcome());
        Assert.assertEquals("not_authorized", redir.errorCode());

        // 3. HTTP 503 persistence_uncertain, HTTP 500: UNAVAILABLE, ZERO retry!
        ManagedDiscoveryClient.LookupResult pers = runSingleAttemptCheck(caPath, validCtx, conn -> {
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(503, "Service Unavailable", "persistence_uncertain", Long.valueOf(50L));
        });
        Assert.assertTrue(pers.isUnavailable());
        Assert.assertEquals("persistence_uncertain", pers.reason());

        ManagedDiscoveryClient.LookupResult http500 = runSingleAttemptCheck(caPath, validCtx, conn -> {
            conn.readUpgradeRequest();
            conn.sendRawHttp("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n");
        });
        Assert.assertTrue(http500.isUnavailable());

        // 4. Untrusted server CA TLS handshake failure: ZERO retry!
        SSLContext rogueCtx = TestC5DiscoveryServer.buildServerSslContext(rogueCert, null);
        ManagedDiscoveryClient.LookupResult untrusted = runSingleAttemptCheck(caPath, rogueCtx, conn -> conn.readUpgradeRequest());
        Assert.assertTrue(untrusted.isUnavailable());

        // 5. Server certificate SAN mismatch: ZERO retry!
        SSLContext wrongSanCtx = TestC5DiscoveryServer.buildServerSslContext(wrongSanCert, null);
        ManagedDiscoveryClient.LookupResult sanMismatch = runSingleAttemptCheck(caPath, wrongSanCtx, conn -> conn.readUpgradeRequest());
        Assert.assertTrue(sanMismatch.isUnavailable());

        // 6. ConnectStep.DIAL (ConnectException): ZERO retry (1 dial attempt only)!
        //    Use a deterministic SocketConnector rather than a closed ephemeral ServerSocket to avoid close-then-connect TOCTOU races.
        final int closedPort = 8443;
        final List<InetSocketAddress> dialEndpoints = new CopyOnWriteArrayList<InetSocketAddress>();
        final List<Socket> dialSockets = new CopyOnWriteArrayList<Socket>();
        final List<Integer> dialTimeouts = new CopyOnWriteArrayList<Integer>();
        CoordinatorDiscoveryClient.SocketConnector refusingConnector = (socket, endpoint, timeoutMs) -> {
            dialSockets.add(socket);
            dialEndpoints.add(endpoint);
            dialTimeouts.add(Integer.valueOf(timeoutMs));
            throw new ConnectException("Connection refused");
        };
        CoordinatorDiscoveryConfig closedCfg = CoordinatorDiscoveryConfig.fromConnectString(
                "wss::discovery=" + LB_HOST + ":" + closedPort + ";discovery_tls_roots=" + caPath + ";"
        );
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                closedCfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"), refusingConnector)) {
            ManagedDiscoveryClient.LookupResult dialFail = client.lookupFresh(5_000L);
            Assert.assertTrue(dialFail.isUnavailable());
            Assert.assertEquals("authority_unavailable", dialFail.reason());
            Assert.assertNotNull(dialFail.failure());
            Assert.assertTrue(
                    "ConnectStep.DIAL failure message must report dial refusal, got: " + dialFail.failure(),
                    dialFail.failure().contains("could not be reached: Connection refused")
            );
            Assert.assertNotNull(dialFail.failureCause());
            Assert.assertTrue(
                    "ConnectStep.DIAL failure cause must wrap ConnectException, got " + dialFail.failureCause(),
                    dialFail.failureCause().getCause() instanceof ConnectException
            );
            Assert.assertEquals(
                    "ConnectStep.DIAL ConnectException must NOT retry on single LB",
                    Collections.singletonList(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), closedPort)),
                    dialEndpoints
            );
            Assert.assertEquals(1, dialSockets.size());
            Assert.assertTrue("failed dial candidate socket must be closed", dialSockets.get(0).isClosed());
            Assert.assertEquals(1, dialTimeouts.size());
            Assert.assertTrue(
                    "dial timeout must be bounded within lookup budget, got " + dialTimeouts.get(0),
                    dialTimeouts.get(0).intValue() > 0 && dialTimeouts.get(0).intValue() <= 5_000
            );
            assertActiveLookupTrackingEmpty(client);
        }

        // 7. ConnectStep.TLS TCP RST during TLS handshake (raw TCP accept + SO_LINGER=0): ZERO retry!
        final AtomicInteger tlsResetAccepts = new AtomicInteger();
        try (ServerSocket rawResetServer = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"))) {
            Thread resetAccept = new Thread(() -> {
                while (!rawResetServer.isClosed()) {
                    try (Socket s = rawResetServer.accept()) {
                        tlsResetAccepts.incrementAndGet();
                        s.setSoLinger(true, 0);
                        s.getInputStream().read();
                    } catch (IOException ignored) {
                        if (rawResetServer.isClosed()) {
                            return;
                        }
                    }
                }
            }, "tls-rst-server");
            resetAccept.setDaemon(true);
            resetAccept.start();

            CoordinatorDiscoveryConfig rstCfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + rawResetServer.getLocalPort() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    rstCfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult tlsRst = client.lookupFresh(5_000L);
                Assert.assertTrue(tlsRst.isUnavailable());
                Assert.assertEquals("ConnectStep.TLS TCP RST must NOT retry on single LB", 1, tlsResetAccepts.get());
            }
            rawResetServer.close();
            resetAccept.join(2_000L);
        }

        // 8. Authority header mismatch (server returns AUTH_ID_OTHER when client pinned AUTH_ID): ZERO retry!
        ManagedDiscoveryClient.LookupResult authDrift = runSingleAttemptCheck(caPath, validCtx, AUTH_ID, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID_OTHER);
        });
        Assert.assertTrue(authDrift.isUnavailable());
        Assert.assertTrue(authDrift.failure(), authDrift.failure().contains("X-QuestDB-Authority header mismatch"));

        // 9. WS Close 1008 Policy Violation, 1000 Normal Closure, and empty close payload: ZERO retry!
        ManagedDiscoveryClient.LookupResult close1008 = runSingleAttemptCheck(caPath, validCtx, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            conn.readClientTextFrame();
            conn.sendCloseFrame(1008);
        });
        Assert.assertTrue(close1008.isUnavailable());

        ManagedDiscoveryClient.LookupResult close1000 = runSingleAttemptCheck(caPath, validCtx, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            conn.readClientTextFrame();
            conn.sendCloseFrame(1000);
        });
        Assert.assertTrue(close1000.isUnavailable());

        ManagedDiscoveryClient.LookupResult closeEmpty = runSingleAttemptCheck(caPath, validCtx, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            conn.readClientTextFrame();
            conn.sendFrame(0x8, new byte[0]);
        });
        Assert.assertTrue(closeEmpty.isUnavailable());

        // 10. Malformed retry_after_ms in WS WireErrorReply (negative, string, > u32::MAX): protocol error, ZERO retry!
        String[] badRetryAfterValues = {"-1", "\"100\"", "4294967296"};
        for (int i = 0; i < badRetryAfterValues.length; i++) {
            final String badVal = badRetryAfterValues[i];
            ManagedDiscoveryClient.LookupResult bad = runSingleAttemptCheck(caPath, validCtx, conn -> {
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                String json = "{\"format\":\"mc/1\",\"request_id\":\"" + reqId
                        + "\",\"error\":{\"code\":\"authority_unavailable\",\"operation_id\":null,\"retry_after_ms\":"
                        + badVal + "}}";
                conn.sendTextFrame(json);
            });
            Assert.assertTrue("bad retry_after_ms=" + badVal, bad.isUnavailable());
            Assert.assertTrue("bad retry_after_ms=" + badVal + ": " + bad.failure(),
                    bad.failure().contains("broke the discovery protocol"));
        }
    }

    @Test
    public void testMultiIpDnsIterationFailoverIpv4Ipv6DeduplicationAndFlatSuppressedChain() throws Exception {
        Path dir = tmp.newFolder("multi-ip-dns").toPath();
        CertAndKey ca = ManagedTestPki.createCa("dns-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, null);
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot snapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor cur = cursor(AUTH_ID, 5L);

        // Bind server on IPv4 127.0.0.1 and deterministically refuse IPv6 ::1 in SocketConnector so the
        // test does not assume ::1:<port> is unoccupied by another IPV6_V6ONLY listener on the host.
        final InetAddress ipv4Loopback = InetAddress.getByName("127.0.0.1");
        final InetAddress ipv6Loopback = InetAddress.getByName("::1");
        final CountDownLatch watchServerRelease = new CountDownLatch(1);

        try (MockLbServer ipv4Server = new MockLbServer(serverCtx, false, ipv4Loopback, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            if (reqJson.contains("resume_after")) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cur, snapshot));
                try {
                    watchServerRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            } else {
                conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
            }
        })) {
            final int port = ipv4Server.port();
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + port + ";discovery_tls_roots=" + caPath + ";"
            );

            // 1. Verified deduplication: [::1, ::1, 127.0.0.1, 127.0.0.1] dials ::1 ONCE and 127.0.0.1 ONCE (2 total, not 4!).
            final AtomicInteger resolveCalls = new AtomicInteger();
            final List<InetSocketAddress> dialedEndpoints = new CopyOnWriteArrayList<InetSocketAddress>();
            final List<Socket> refusedV6Sockets = new CopyOnWriteArrayList<Socket>();
            CoordinatorDiscoveryClient.SocketConnector recordingConnector = (socket, endpoint, timeoutMs) -> {
                dialedEndpoints.add(endpoint);
                if (ipv6Loopback.equals(endpoint.getAddress())) {
                    refusedV6Sockets.add(socket);
                    throw new ConnectException("Connection refused");
                }
                socket.connect(endpoint, timeoutMs);
            };
            CoordinatorDiscoveryClient.HostResolver v6ThenV4 = host -> {
                Assert.assertEquals(LB_HOST, host);
                resolveCalls.incrementAndGet();
                return new InetAddress[]{ipv6Loopback, ipv6Loopback, ipv4Loopback, ipv4Loopback};
            };
            final List<InetSocketAddress> expectedDialOrder = Arrays.asList(
                    new InetSocketAddress(ipv6Loopback, port),
                    new InetSocketAddress(ipv4Loopback, port)
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, v6ThenV4, recordingConnector)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertTrue("multi-IP failover must succeed, got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                Assert.assertEquals(1, resolveCalls.get());
                Assert.assertEquals(
                        "duplicate IPs must be deduplicated (1 dead ::1 + 1 live 127.0.0.1 = 2 dials)",
                        expectedDialOrder,
                        dialedEndpoints
                );
                Assert.assertEquals(1, refusedV6Sockets.size());
                Assert.assertTrue("refused ::1 candidate socket must be closed", refusedV6Sockets.get(0).isClosed());
                assertActiveLookupTrackingEmpty(client);

                // 2. Watch also fails over across multi-IP DNS [::1, 127.0.0.1] and attaches cleanly!
                dialedEndpoints.clear();
                refusedV6Sockets.clear();
                CountDownLatch watchAttached = new CountDownLatch(1);
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        if (c.equals(cur)) {
                            watchAttached.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("watch must fail over to live IP", watchAttached.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(
                            "watch must deduplicate and dial ::1 once then 127.0.0.1 once",
                            expectedDialOrder,
                            dialedEndpoints
                    );
                    Assert.assertEquals(1, refusedV6Sockets.size());
                    Assert.assertTrue("watch refused ::1 candidate socket must be closed", refusedV6Sockets.get(0).isClosed());
                } finally {
                    try {
                        handle.close();
                    } finally {
                        watchServerRelease.countDown();
                    }
                }
            }
        }

        // 3. Reverse direction: bind server on IPv6 ::1 and deterministically refuse IPv4 127.0.0.1 so
        //    IPv4->IPv6 failover does not depend on 127.0.0.1:<port> being unoccupied on the host.
        boolean ipv6Available = false;
        MockLbServer ipv6Server = null;
        try {
            ipv6Server = new MockLbServer(serverCtx, false, ipv6Loopback, conn -> {
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
            });
            ipv6Available = true;
        } catch (IOException ignored) {
            // Host without IPv6 loopback enabled
        }
        if (ipv6Available) {
            try (MockLbServer srv = ipv6Server) {
                final int v6Port = srv.port();
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + LB_HOST + ":" + v6Port + ";discovery_tls_roots=" + caPath + ";"
                );
                final List<InetSocketAddress> v4ToV6Dialed = new CopyOnWriteArrayList<InetSocketAddress>();
                final List<Socket> refusedV4Sockets = new CopyOnWriteArrayList<Socket>();
                CoordinatorDiscoveryClient.SocketConnector v4RefuseThenRealV6 = (socket, endpoint, timeoutMs) -> {
                    v4ToV6Dialed.add(endpoint);
                    if (ipv4Loopback.equals(endpoint.getAddress())) {
                        refusedV4Sockets.add(socket);
                        throw new ConnectException("Connection refused");
                    }
                    socket.connect(endpoint, timeoutMs);
                };
                CoordinatorDiscoveryClient.HostResolver v4ThenV6 = host -> new InetAddress[]{ipv4Loopback, ipv6Loopback};
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        cfg, System::nanoTime, v4ThenV6, v4RefuseThenRealV6)) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    Assert.assertTrue("IPv4->IPv6 failover must succeed, got " + res, res.isActive());
                    Assert.assertEquals(
                            "IPv4->IPv6 failover must dial 127.0.0.1 first then ::1",
                            Arrays.asList(
                                    new InetSocketAddress(ipv4Loopback, v6Port),
                                    new InetSocketAddress(ipv6Loopback, v6Port)
                            ),
                            v4ToV6Dialed
                    );
                    Assert.assertEquals(1, refusedV4Sockets.size());
                    Assert.assertTrue("refused 127.0.0.1 candidate socket must be closed", refusedV4Sockets.get(0).isClosed());
                    assertActiveLookupTrackingEmpty(client);
                }
            }
        }

        // 3b. Post-TCP multi-IP DNS rotation on single-LB retry and watch reconnect (e.g., cross-zone-off NLB / headless
        //     Service returning [badIp, goodIp]): if ip0 accepts TCP+TLS and returns 503/1001, retry/reconnect MUST
        //     rotate to ip1 instead of sticking on ip0!
        if (ipv6Available) {
            final CountDownLatch postTcpWatchAttached = new CountDownLatch(1);
            final CountDownLatch postTcpWatchRelease = new CountDownLatch(1);
            final AtomicInteger badIpHits = new AtomicInteger();
            final AtomicInteger goodIpHits = new AtomicInteger();
            MockLbServer badIpv4 = new MockLbServer(serverCtx, false, ipv4Loopback, conn -> {
                badIpHits.incrementAndGet();
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(50L));
            });
            MockLbServer goodIpv6 = null;
            try {
                goodIpv6 = new MockLbServer(serverCtx, false, ipv6Loopback, badIpv4.port(), conn -> {
                    goodIpHits.incrementAndGet();
                    Map<String, String> headers = conn.readUpgradeRequest();
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqJson = conn.readClientTextFrame();
                    String reqId = extractRequestId(reqJson);
                    if (reqJson.contains("resume_after")) {
                        conn.sendTextFrame(snapshotFrameJson(reqId, cur, snapshot));
                        try {
                            postTcpWatchRelease.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
                    }
                });
            } catch (IOException ignored) {
                // Skip dual-bind test if OS forbids binding 127.0.0.1 and ::1 on the same port.
            }
            try {
                if (goodIpv6 != null) {
                    CoordinatorDiscoveryConfig rotCfg = CoordinatorDiscoveryConfig.fromConnectString(
                            "wss::discovery=" + LB_HOST + ":" + badIpv4.port() + ";discovery_tls_roots=" + caPath + ";"
                    );
                    CoordinatorDiscoveryClient.HostResolver badThenGood = host -> new InetAddress[]{ipv4Loopback, ipv6Loopback};
                    try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(rotCfg, System::nanoTime, badThenGood)) {
                        ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                        Assert.assertTrue("lookup retry must rotate from 503 ip0 to healthy ip1, got " + res, res.isActive());
                        Assert.assertEquals(1, badIpHits.get());
                        Assert.assertEquals(1, goodIpHits.get());

                        ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                                if (c.equals(cur)) {
                                    postTcpWatchAttached.countDown();
                                }
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                            }
                        });
                        try {
                            Assert.assertTrue("watch reconnect must rotate from 503 ip0 to healthy ip1",
                                    postTcpWatchAttached.await(5, TimeUnit.SECONDS));
                            Assert.assertTrue("expected >= 2 bad IP hits (1 lookup + 1 watch) and >= 2 good IP hits",
                                    badIpHits.get() >= 2 && goodIpHits.get() >= 2);
                        } finally {
                            postTcpWatchRelease.countDown();
                            handle.close();
                        }
                    }
                }
            } finally {
                if (goodIpv6 != null) {
                    goodIpv6.close();
                }
                badIpv4.close();
            }
        }

        // 4. Cap at MAX_RESOLVED_IPS (64) and flat suppressed error chain capped at MAX_SUPPRESSED_DIAL_ERRORS (16):
        //    use a SocketConnector throwing ConnectException immediately so 70 unique IPs test deterministically on any OS.
        final int closedPort = 8443;
        final InetAddress[] seventyUnique = new InetAddress[70];
        for (int i = 0; i < seventyUnique.length; i++) {
            seventyUnique[i] = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 0, (byte) (i + 1)});
        }
        final List<InetSocketAddress> cappedDialed = new CopyOnWriteArrayList<InetSocketAddress>();
        final List<Socket> attemptedSockets = new CopyOnWriteArrayList<Socket>();
        CoordinatorDiscoveryClient.SocketConnector refusingConnector = (socket, endpoint, timeoutMs) -> {
            attemptedSockets.add(socket);
            cappedDialed.add(endpoint);
            throw new ConnectException("Connection refused");
        };
        CoordinatorDiscoveryConfig deadCfg = CoordinatorDiscoveryConfig.fromConnectString(
                "wss::discovery=" + LB_HOST + ":" + closedPort + ";discovery_tls_roots=" + caPath + ";"
        );
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                deadCfg, System::nanoTime, host -> seventyUnique, refusingConnector)) {
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(3_000L);
            Assert.assertTrue(res.isUnavailable());
            Assert.assertEquals("unique resolved IPs must be capped at 64", 64, cappedDialed.size());
            for (int i = 0; i < 64; i++) {
                Assert.assertEquals(new InetSocketAddress(seventyUnique[i], closedPort), cappedDialed.get(i));
                Assert.assertTrue("failed candidate socket must be closed", attemptedSockets.get(i).isClosed());
            }
            Assert.assertNotNull(res.failureCause());
            Throwable rootDial = res.failureCause().getCause();
            Assert.assertNotNull(rootDial);
            Throwable[] suppressed = rootDial.getSuppressed();
            Assert.assertEquals("suppressed dial errors must be capped at exact 16", 16, suppressed.length);
            for (int i = 0; i < suppressed.length; i++) {
                Assert.assertEquals("suppressed error chain must stay flat (depth 1)",
                        0, suppressed[i].getSuppressed().length);
            }
        }

        // 4b. IP-order-independent dial error classification (R2-4):
        //     [timeout, refuse] and [refuse, timeout] must both classify as ConnectException when deadline remains,
        //     and both classify as request_timeout (SocketTimeoutException) when deadline is exhausted!
        final InetAddress ipA = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 1, 1});
        final InetAddress ipB = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 1, 2});
        for (final boolean exhaustDeadline : new boolean[]{false, true}) {
            for (final boolean timeoutFirst : new boolean[]{true, false}) {
                final AtomicLong manualClockNanos = new AtomicLong(1_000_000_000L);
                final InetAddress[] order = timeoutFirst ? new InetAddress[]{ipA, ipB} : new InetAddress[]{ipB, ipA};
                final List<InetSocketAddress> orderDialed = new CopyOnWriteArrayList<InetSocketAddress>();
                CoordinatorDiscoveryClient.SocketConnector scriptedOrderConnector = (socket, endpoint, timeoutMs) -> {
                    int s = orderDialed.size();
                    orderDialed.add(endpoint);
                    boolean isTimeoutStep = (timeoutFirst && s == 0) || (!timeoutFirst && s == 1);
                    if (isTimeoutStep) {
                        if (exhaustDeadline) {
                            manualClockNanos.addAndGet(TimeUnit.SECONDS.toNanos(10L));
                        }
                        throw new SocketTimeoutException("connect timed out");
                    }
                    throw new ConnectException("Connection refused");
                };
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        deadCfg, manualClockNanos::get, host -> order, scriptedOrderConnector)) {
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                    Assert.assertTrue(res.isUnavailable());
                    List<InetSocketAddress> expectedOrderDialed = exhaustDeadline && timeoutFirst
                            ? Collections.singletonList(new InetSocketAddress(order[0], closedPort))
                            : Arrays.asList(
                                    new InetSocketAddress(order[0], closedPort),
                                    new InetSocketAddress(order[1], closedPort)
                            );
                    Assert.assertEquals(expectedOrderDialed, orderDialed);
                    if (exhaustDeadline) {
                        Assert.assertEquals("exhausted deadline must report request_timeout regardless of IP order (timeoutFirst="
                                + timeoutFirst + ")", "request_timeout", res.reason());
                        Assert.assertTrue(res.failureCause() instanceof SocketTimeoutException);
                    } else {
                        Assert.assertEquals("non-exhausted mixed timeout+refuse must report non-timeout failure regardless of IP order (timeoutFirst="
                                + timeoutFirst + ")", "authority_unavailable", res.reason());
                        Assert.assertTrue(res.failureCause().getCause() instanceof ConnectException);
                        Assert.assertEquals(1, res.failureCause().getCause().getSuppressed().length);
                    }
                }
            }
        }

        // 5. Empty / null / UnknownHostException (including OS-formatted messages) fail closed.
        CoordinatorDiscoveryClient.HostResolver[] badResolvers = {
                host -> new InetAddress[0],
                host -> null,
                host -> {
                    throw new UnknownHostException(host);
                },
                host -> {
                    throw new UnknownHostException(host + ": nodename nor servname provided");
                },
                host -> {
                    throw new UnknownHostException("No such host is known (" + host + ")");
                }
        };
        for (int i = 0; i < badResolvers.length; i++) {
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(deadCfg, System::nanoTime, badResolvers[i])) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                Assert.assertTrue(res.isUnavailable());
                Assert.assertTrue(res.failure(), res.failure().endsWith("unknown host " + LB_HOST));
            }
        }
    }

    @Test
    public void testConstructorRejectsNullSocketConnectorAndClosesSocketOnRuntimeFailure() throws Exception {
        Path dir = tmp.newFolder("socket-connector-contract").toPath();
        CertAndKey ca = ManagedTestPki.createCa("connector-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");
        CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                "wss::discovery=" + LB_HOST + ":8443;discovery_tls_roots=" + caPath + ";"
        );

        try {
            new CoordinatorDiscoveryClient(null, System::nanoTime, InetAddress::getAllByName, Socket::connect);
            Assert.fail("expected IllegalArgumentException for null config");
        } catch (IllegalArgumentException e) {
            Assert.assertEquals("config cannot be null", e.getMessage());
        }
        try {
            new CoordinatorDiscoveryClient(cfg, null, InetAddress::getAllByName, Socket::connect);
            Assert.fail("expected IllegalArgumentException for null nanoClock");
        } catch (IllegalArgumentException e) {
            Assert.assertEquals("nanoClock cannot be null", e.getMessage());
        }
        try {
            new CoordinatorDiscoveryClient(cfg, System::nanoTime, null, Socket::connect);
            Assert.fail("expected IllegalArgumentException for null hostResolver");
        } catch (IllegalArgumentException e) {
            Assert.assertEquals("hostResolver cannot be null", e.getMessage());
        }
        try {
            new CoordinatorDiscoveryClient(cfg, System::nanoTime, InetAddress::getAllByName, null);
            Assert.fail("expected IllegalArgumentException for null socketConnector");
        } catch (IllegalArgumentException e) {
            Assert.assertEquals("socketConnector cannot be null", e.getMessage());
        }

        final AtomicReference<Socket> createdSocket = new AtomicReference<Socket>();
        CoordinatorDiscoveryClient.SocketConnector throwingConnector = (socket, endpoint, timeoutMs) -> {
            createdSocket.set(socket);
            throw new IllegalStateException("injected connector failure");
        };
        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"), throwingConnector)) {
            try {
                client.lookupFresh(2_000L);
                Assert.fail("expected IllegalStateException to propagate");
            } catch (IllegalStateException e) {
                Assert.assertEquals("injected connector failure", e.getMessage());
            }
            Assert.assertNotNull(createdSocket.get());
            Assert.assertTrue("candidate socket must be closed on connector runtime failure",
                    createdSocket.get().isClosed());
            assertActiveLookupTrackingEmpty(client);
        }
    }

    @Test
    public void testDialResolvedAddressesPerIpTimeoutSplittingCapFloorAndTcpNoDelay() throws Exception {
        try (Socket fresh = new Socket()) {
            Assert.assertFalse("fresh Socket must default TCP_NODELAY to false", fresh.getTcpNoDelay());
        }

        Path dir = tmp.newFolder("dial-per-ip-timeout-nodelay").toPath();
        CertAndKey ca = ManagedTestPki.createCa("dial-budget-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");

        CoordinatorDiscoveryConfig deadCfg = CoordinatorDiscoveryConfig.fromConnectString(
                "wss::discovery=" + LB_HOST + ":8443;discovery_tls_roots=" + caPath + ";"
        );
        final InetAddress ip0 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 1});
        final InetAddress ip1 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 2});
        final InetAddress ip2 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 3});
        final InetAddress ip3 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 4});

        // 1. Multi-IP 5s cap (remainingIps > 1), dynamic recomputation as clock advances,
        //    division below cap, and uncapped full remaining budget for the final IP.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                new InetAddress[]{ip0, ip1, ip2, ip3},
                25_000L,
                new long[]{
                        TimeUnit.MILLISECONDS.toNanos(5_000L),
                        TimeUnit.MILLISECONDS.toNanos(11_000L),
                        TimeUnit.MILLISECONDS.toNanos(1_000L),
                        0L
                },
                new boolean[]{true, false, false, false},
                Arrays.asList(5_000, 5_000, 4_500, 8_000),
                "authority_unavailable",
                null
        );

        // 2. Exact 5_000 ms cap boundary (4_999 vs 5_000 vs 5_001 -> 5_000) while remainingIps > 1,
        //    plus uncapped remaining budget on the final IP.
        final InetAddress[] threeIps = new InetAddress[]{ip0, ip1, ip2};
        final long[] zeroAdvance3 = new long[]{0L, 0L, 0L};
        final boolean[] allRefuse3 = new boolean[]{false, false, false};
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg, threeIps, 14_997L, zeroAdvance3, allRefuse3,
                Arrays.asList(4_999, 5_000, 14_997), "authority_unavailable", null
        );
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg, threeIps, 15_000L, zeroAdvance3, allRefuse3,
                Arrays.asList(5_000, 5_000, 15_000), "authority_unavailable", null
        );
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg, threeIps, 15_003L, zeroAdvance3, allRefuse3,
                Arrays.asList(5_000, 5_000, 15_003), "authority_unavailable", null
        );

        // 3. Integer-division truncation and shrinking budget when all slices stay below the 5s cap.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                threeIps,
                1_000L,
                new long[]{
                        TimeUnit.MILLISECONDS.toNanos(100L),
                        TimeUnit.MILLISECONDS.toNanos(200L),
                        0L
                },
                allRefuse3,
                Arrays.asList(333, 450, 700),
                "authority_unavailable",
                null
        );

        // 4. Floor at 1 ms when addrRemainingMs < remainingIps (must never pass 0 == infinite connect timeout),
        //    including sub-millisecond remaining nanos.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                new InetAddress[]{ip0, ip1, ip2, ip3},
                2L,
                new long[]{0L, 0L, 0L, 0L},
                new boolean[]{false, false, false, false},
                Arrays.asList(1, 1, 1, 2),
                "authority_unavailable",
                null
        );
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                threeIps,
                2L,
                new long[]{1_500_000L, 0L, 0L},
                allRefuse3,
                Arrays.asList(1, 1, 1),
                "authority_unavailable",
                null
        );

        // 5. Single resolved IP gets full budget (> 5s) immediately, and remaining budget > Integer.MAX_VALUE
        //    clamps to Integer.MAX_VALUE on the final IP instead of overflowing int.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                new InetAddress[]{ip0},
                12_000L,
                new long[]{0L},
                new boolean[]{false},
                Collections.singletonList(12_000),
                "authority_unavailable",
                null
        );
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                new InetAddress[]{ip0, ip1},
                (long) Integer.MAX_VALUE + 10_000L,
                new long[]{0L, 0L},
                new boolean[]{false, false},
                Arrays.asList(5_000, Integer.MAX_VALUE),
                "authority_unavailable",
                null
        );

        // 6a. Mid-walk deadline exhaustion with timeoutError != null, nonTimeoutError == null.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                threeIps,
                1_000L,
                new long[]{TimeUnit.MILLISECONDS.toNanos(1_000L), 0L, 0L},
                new boolean[]{true, false, false},
                Collections.singletonList(333),
                "request_timeout",
                null
        );

        // 6b. Mid-walk deadline exhaustion with timeoutError == null, nonTimeoutError != null:
        //     must still stop before ip1, classify as request_timeout, and preserve ConnectException as suppressed.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                threeIps,
                1_000L,
                new long[]{TimeUnit.MILLISECONDS.toNanos(1_000L), 0L, 0L},
                allRefuse3,
                Collections.singletonList(333),
                "request_timeout",
                ConnectException.class
        );

        // 6c. Mid-walk deadline exhaustion with both nonTimeoutError != null (step 0) and timeoutError != null (step 1):
        //     must stop before ip2, classify as request_timeout, and attach ConnectException as suppressed on timeoutError.
        assertPerIpDialBudgetAndTcpNoDelay(
                deadCfg,
                threeIps,
                1_000L,
                new long[]{
                        TimeUnit.MILLISECONDS.toNanos(100L),
                        TimeUnit.MILLISECONDS.toNanos(900L),
                        0L
                },
                new boolean[]{false, true, false},
                Arrays.asList(333, 450),
                "request_timeout",
                ConnectException.class
        );
    }

    @Test
    public void testDialResolvedAddressesLiveFailoverWatchAndRotatedRetryPerIpBudget() throws Exception {
        Path dir = tmp.newFolder("dial-live-watch-rotated-budget").toPath();
        CertAndKey ca = ManagedTestPki.createCa("dial-live-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, null);
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot snapshot = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor cur = cursor(AUTH_ID, 7L);
        final InetAddress ip0 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 1});
        final InetAddress ip1 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 2});
        final InetAddress ip2 = InetAddress.getByAddress(LB_HOST, new byte[]{10, (byte) 254, 2, 3});
        final InetAddress ipv4Loopback = InetAddress.getByName("127.0.0.1");
        final AtomicBoolean return503Once = new AtomicBoolean(false);
        final CountDownLatch watchServerRelease = new CountDownLatch(1);

        try (MockLbServer ipv4Server = new MockLbServer(serverCtx, false, ipv4Loopback, conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            if (return503Once.compareAndSet(true, false)) {
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(0L));
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            if (reqJson.contains("resume_after")) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cur, snapshot));
                try {
                    watchServerRelease.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            } else {
                conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
            }
        })) {
            final int livePort = ipv4Server.port();
            CoordinatorDiscoveryConfig liveCfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + livePort + ";discovery_tls_roots=" + caPath + ";"
            );

            // 1. Live lookupFresh(18_000L) and watch(WATCH_ATTACH_TIMEOUT_MILLIS = 10_000L) at dialStartOffset == 0.
            final AtomicLong manualClockNanos = new AtomicLong(1_000_000_000L);
            final AtomicReference<long[]> stepAdvanceRef = new AtomicReference<long[]>(new long[]{
                    TimeUnit.MILLISECONDS.toNanos(10_000L),
                    TimeUnit.MILLISECONDS.toNanos(500L),
                    0L
            });
            final DialRecorder recorder = new DialRecorder();
            CoordinatorDiscoveryClient.HostResolver resolver = host -> {
                Assert.assertEquals(LB_HOST, host);
                return new InetAddress[]{ip0, ip1, ipv4Loopback};
            };
            CoordinatorDiscoveryClient.SocketConnector liveConnector = (socket, endpoint, timeoutMs) -> {
                int idx = recorder.record(socket, endpoint, timeoutMs);
                long[] advances = stepAdvanceRef.get();
                if (idx < advances.length && advances[idx] != 0L) {
                    manualClockNanos.addAndGet(advances[idx]);
                }
                if (!ipv4Loopback.equals(endpoint.getAddress())) {
                    recorder.recordFailed(socket);
                    throw new ConnectException("Connection refused");
                }
                socket.connect(endpoint, timeoutMs);
            };
            final List<InetSocketAddress> expectedLiveOrder = Arrays.asList(
                    new InetSocketAddress(ip0, livePort),
                    new InetSocketAddress(ip1, livePort),
                    new InetSocketAddress(ipv4Loopback, livePort)
            );

            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    liveCfg, manualClockNanos::get, resolver, liveConnector)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(18_000L);
                Assert.assertTrue("live multi-IP failover must succeed, got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                recorder.assertRecorded(expectedLiveOrder, Arrays.asList(5_000, 4_000, 7_500), 2, "live lookup");
                assertActiveLookupTrackingEmpty(client);

                // Watch attach path uses WATCH_ATTACH_TIMEOUT_MILLIS (10_000 ms): [10_000/3, 10_000/2, 10_000].
                recorder.clear();
                stepAdvanceRef.set(new long[]{0L, 0L, 0L});

                final CountDownLatch watchAttached = new CountDownLatch(1);
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        if (c.equals(cur)) {
                            watchAttached.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("watch must attach on live final IP", watchAttached.await(5, TimeUnit.SECONDS));
                    recorder.assertRecorded(expectedLiveOrder, Arrays.asList(3_333, 5_000, 10_000), 2, "live watch");
                } finally {
                    try {
                        handle.close();
                    } finally {
                        watchServerRelease.countDown();
                    }
                }
            }

            // 2. Rotated multi-IP retry (dialStartOffset == 1): remainingIps MUST use stepIdx, not addrIdx.
            //    Attempt 0 hits ipv4Loopback (addrIdx=0, 12_000/3 = 4_000) -> 503 retryable.
            //    Attempt 1 starts at addrIdx=1: [ip1 (step 0, rem=3 -> 4_000), ip2 (step 1, addrIdx=2, rem=2 -> 5_000 cap,
            //    blackholed for its allotted timeoutMs), ipv4Loopback (step 2, addrIdx=0, rem=1 -> uncapped 7_000 -> OK)].
            //    If remainingIps mistakenly used addrIdx, ip2 (addrIdx=2) would get all 12_000 ms and starve ipv4Loopback!
            return503Once.set(true);
            manualClockNanos.set(1_000_000_000L);
            recorder.clear();
            CoordinatorDiscoveryClient.HostResolver rotatedResolver = host -> {
                Assert.assertEquals(LB_HOST, host);
                return new InetAddress[]{ipv4Loopback, ip1, ip2};
            };
            CoordinatorDiscoveryClient.SocketConnector rotatedConnector = (socket, endpoint, timeoutMs) -> {
                recorder.record(socket, endpoint, timeoutMs);
                InetAddress addr = endpoint.getAddress();
                if (ip1.equals(addr)) {
                    recorder.recordFailed(socket);
                    throw new ConnectException("Connection refused");
                }
                if (ip2.equals(addr)) {
                    recorder.recordFailed(socket);
                    manualClockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(timeoutMs));
                    throw new SocketTimeoutException("connect timed out");
                }
                socket.connect(endpoint, timeoutMs);
            };
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    liveCfg, manualClockNanos::get, rotatedResolver, rotatedConnector)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(12_000L);
                Assert.assertTrue("rotated retry must cap non-final ip2 and succeed on final ipv4Loopback, got " + res,
                        res.isActive());
                Assert.assertEquals(binding, res.binding());
                recorder.assertRecorded(
                        Arrays.asList(
                                new InetSocketAddress(ipv4Loopback, livePort),
                                new InetSocketAddress(ip1, livePort),
                                new InetSocketAddress(ip2, livePort),
                                new InetSocketAddress(ipv4Loopback, livePort)
                        ),
                        Arrays.asList(4_000, 4_000, 5_000, 7_000),
                        2,
                        "rotated retry"
                );
                assertActiveLookupTrackingEmpty(client);
            }
        }
    }

    @Test
    public void testUnknownHostExceptionNormalizationAcrossPlatforms() throws Exception {
        final String targetHost = "no-such-host.invalid";
        final String expectedFailure = "coordinator " + targetHost + ":9012 could not be reached: unknown host " + targetHost;
        final CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig
                .builder(new ManagedScope(AUTH_ID, "prod", STORAGE_NS), SSLContext.getDefault())
                .addEndpoint("wss://" + targetHost + ":9012/v1/discovery")
                .build();

        final SocketTimeoutException dnsTimeout = new SocketTimeoutException("upstream DNS read timed out");
        final UnknownHostException exactHost = new UnknownHostException(targetHost);
        // Custom JDK 18+ InetAddressResolver SPIs may attach a SocketTimeoutException cause to
        // UnknownHostException; both exact-host and non-exact messages must classify uniformly as
        // authority_unavailable (unknown host) without being unwrapped by the SSLException handshake-timeout path.
        final UnknownHostException exactWithSteCause = new UnknownHostException(targetHost);
        exactWithSteCause.initCause(dnsTimeout);
        final UnknownHostException nonExactWithSteCause = new UnknownHostException("DNS lookup timed out (" + targetHost + ")");
        nonExactWithSteCause.initCause(dnsTimeout);
        final UnknownHostException[] platformErrors = {
                exactHost,
                exactWithSteCause,
                new UnknownHostException(targetHost + ": nodename nor servname provided"),
                new UnknownHostException(targetHost + ": Name or service not known"),
                new UnknownHostException("No such host is known (" + targetHost + ")"),
                new UnknownHostException("The requested name is valid, but no data of the requested type was found (" + targetHost + ")"),
                new UnknownHostException("Der angegebene Host ist unbekannt (" + targetHost + ")"),
                new UnknownHostException("No such host is known (" + targetHost.toUpperCase(Locale.ROOT) + ")"),
                new UnknownHostException(targetHost.toUpperCase(Locale.ROOT)),
                new UnknownHostException("Temporary failure in name resolution"),
                new UnknownHostException(),
                new UnknownHostException(""),
                nonExactWithSteCause
        };

        for (int i = 0; i < platformErrors.length; i++) {
            final UnknownHostException original = platformErrors[i];
            final Throwable expectedInnerCause = original.getCause();
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg,
                    System::nanoTime,
                    host -> {
                        Assert.assertEquals(targetHost, host);
                        throw original;
                    })) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(2_000L);
                Assert.assertTrue("case " + i + ": expected unavailable, got " + res, res.isUnavailable());
                Assert.assertEquals("case " + i, "authority_unavailable", res.reason());
                Assert.assertEquals("case " + i, expectedFailure, res.failure());
                Assert.assertNotNull("case " + i, res.failureCause());
                Assert.assertEquals("case " + i, "ConnectFailedException", res.failureCause().getClass().getSimpleName());
                Throwable dialCause = res.failureCause().getCause();
                Assert.assertTrue("case " + i + ": expected UnknownHostException, got " + dialCause,
                        dialCause instanceof UnknownHostException);
                Assert.assertEquals("case " + i, targetHost, dialCause.getMessage());
                if (original == exactHost || original == exactWithSteCause) {
                    Assert.assertSame("case " + i + ": exact-host UnknownHostException must not be redundantly wrapped",
                            original, dialCause);
                    Assert.assertSame("case " + i + ": exact-host UnknownHostException must preserve its original cause",
                            expectedInnerCause, dialCause.getCause());
                } else {
                    Assert.assertNotSame("case " + i + ": non-exact UnknownHostException must be normalized",
                            original, dialCause);
                    Assert.assertSame("case " + i + ": original OS UnknownHostException must be preserved as cause",
                            original, dialCause.getCause());
                    Assert.assertSame("case " + i + ": nested cause of original UnknownHostException must remain intact",
                            expectedInnerCause, dialCause.getCause().getCause());
                }
            }
        }
    }

    @Test
    public void testWatchStateMachineOnGracefulReconnectPreservesResnapshotGate() {
        final ManagedScope scope = new ManagedScope(AUTH_ID, "prod", STORAGE_NS);
        final ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final ManagedBinding b2 = makeBinding(NODE_P2, 2L, 2L, 9444, "p2.internal");
        final DiscoverySnapshot s1 = new DiscoverySnapshot(
                PrimaryProjection.active(b1),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final DiscoverySnapshot s2 = new DiscoverySnapshot(
                PrimaryProjection.active(b2),
                Collections.singletonList(primary(NODE_P2, 2L, 2L, 9444, "p2.internal", "us-east-1a", true))
        );

        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(scope, DB_ID, 5_000L);
        long thresholdNanos = TimeUnit.MILLISECONDS.toNanos(5_000L);
        long t0 = 1_000_000_000L;
        // Before initial snapshot, staleDeadlineNanos == 0L so isSilenceExceeded must be false.
        Assert.assertFalse(sm.isViewStale());
        Assert.assertFalse(sm.isSilenceExceeded(t0));
        Assert.assertFalse(sm.isSilenceExceeded(t0 + thresholdNanos));

        sm.onSnapshot(cursor(AUTH_ID, 1L), s1, t0);
        Assert.assertFalse(sm.isSilenceExceeded(t0));
        Assert.assertFalse(sm.isSilenceExceeded(t0 + thresholdNanos - 1L));
        Assert.assertTrue(sm.isSilenceExceeded(t0 + thresholdNanos));

        long t1 = t0 + 100L;
        Assert.assertEquals(CoordinatorWatchStateMachine.EventAction.DELIVERED,
                sm.onEvent("stream-1", cursor(AUTH_ID, 1L), cursor(AUTH_ID, 2L), s1, t1));
        Assert.assertEquals("stream-1", sm.currentStreamId());
        // onEvent must advance staleDeadlineNanos to t1 + thresholdNanos.
        Assert.assertFalse(sm.isSilenceExceeded(t0 + thresholdNanos));
        Assert.assertFalse(sm.isSilenceExceeded(t1 + thresholdNanos - 1L));
        Assert.assertTrue(sm.isSilenceExceeded(t1 + thresholdNanos));

        // Healthy graceful reconnect resets stream_id while preserving cursor, snapshot, deadline, and fresh state.
        sm.onGracefulReconnect();
        Assert.assertNull(sm.currentStreamId());
        Assert.assertEquals(cursor(AUTH_ID, 2L), sm.currentCursor());
        Assert.assertEquals(s1, sm.currentSnapshot());
        Assert.assertFalse(sm.isResnapshotRequired());
        Assert.assertFalse(sm.isViewStale());
        Assert.assertFalse(sm.isSilenceExceeded(t1 + thresholdNanos - 1L));
        Assert.assertTrue(sm.isSilenceExceeded(t1 + thresholdNanos));

        // After onResnapshotRequired(), onGracefulReconnect() MUST NOT clear resnapshotRequired or allow onEvent().
        sm.onResnapshotRequired();
        Assert.assertTrue(sm.isResnapshotRequired());
        Assert.assertNull(sm.currentSnapshot());
        Assert.assertTrue(sm.isViewStale());
        Assert.assertFalse("discardViewForResnapshot clears staleDeadlineNanos", sm.isSilenceExceeded(t1 + thresholdNanos));

        sm.onGracefulReconnect();
        Assert.assertTrue("onGracefulReconnect must preserve resnapshotRequired=true", sm.isResnapshotRequired());
        Assert.assertNull(sm.currentSnapshot());
        Assert.assertTrue(sm.isViewStale());
        Assert.assertEquals(
                "onEvent without intervening onSnapshot must still require resnapshot",
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm.onEvent("stream-2", cursor(AUTH_ID, 2L), cursor(AUTH_ID, 3L), s2, t1 + 20L)
        );

        // Delivering a fresh snapshot restores fresh state and resets staleDeadlineNanos.
        long t2 = t1 + 30L;
        sm.onSnapshot(cursor(AUTH_ID, 3L), s2, t2);
        Assert.assertFalse(sm.isResnapshotRequired());
        Assert.assertFalse(sm.isViewStale());
        Assert.assertEquals(s2, sm.currentSnapshot());
        Assert.assertFalse(sm.isSilenceExceeded(t2 + thresholdNanos - 1L));
        Assert.assertTrue(sm.isSilenceExceeded(t2 + thresholdNanos));

        // prepareResume must advance staleDeadlineNanos and handle exact 0L wraparound cleanly.
        long tWrap = -thresholdNanos; // tWrap + thresholdNanos == 0L -> stored as 1L
        sm.prepareResume(cursor(AUTH_ID, 4L), tWrap);
        Assert.assertFalse(sm.isViewStale());
        Assert.assertFalse(sm.isSilenceExceeded(0L));
        Assert.assertTrue(sm.isSilenceExceeded(1L));
    }

    @Test
    public void testSingleLbGracefulWsClose1001ResnapshotStalenessAndRetryAfterBounds() throws Exception {
        Path dir = tmp.newFolder("single-lb-watch").toPath();
        CertAndKey ca = ManagedTestPki.createCa("watch-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final ManagedBinding b2 = makeBinding(NODE_P2, 2L, 2L, 9444, "p2.internal");
        final DiscoverySnapshot snap1 = new DiscoverySnapshot(
                PrimaryProjection.active(b1),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final DiscoverySnapshot snap2 = new DiscoverySnapshot(
                PrimaryProjection.active(b2),
                Collections.singletonList(primary(NODE_P2, 2L, 2L, 9444, "p2.internal", "us-east-1a", true))
        );

        // Part A: WS Close 1001 Going Away silently reconnects on a fresh TCP socket, echoes 1001, preserves monotonic
        // cursor, does NOT emit spurious onResnapshotRequired, rejects lagging regression after 1001, and recovers!
        final AtomicInteger connNum = new AtomicInteger();
        final Set<Integer> remotePorts = Collections.newSetFromMap(new ConcurrentHashMap<Integer, Boolean>());
        final CountDownLatch clientEchoed1001 = new CountDownLatch(1);
        final AtomicReference<Object> conn2ResumeAfter = new AtomicReference<Object>("UNSET");
        final CountDownLatch reachedCursor13 = new CountDownLatch(1);
        final CountDownLatch keepAlive = new CountDownLatch(1);
        final List<Long> observedIndices = new CopyOnWriteArrayList<Long>();
        final List<String> resnapshotReasons = new CopyOnWriteArrayList<String>();

        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int c = connNum.incrementAndGet();
            remotePorts.add(Integer.valueOf(conn.socket.getPort()));
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            Map<String, Object> reqObj = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 16_384);
            @SuppressWarnings("unchecked")
            Map<String, Object> payload = (Map<String, Object>) reqObj.get("payload");

            if (c == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 10L), snap1));
                conn.sendTextFrame(eventFrameJson("stream-v1", cursor(AUTH_ID, 10L), cursor(AUTH_ID, 11L), snap1));
                conn.sendCloseFrame(1001);
                if (conn.tryReadClientCloseFrameWithCode(1_000, 1001)) {
                    clientEchoed1001.countDown();
                }
            } else if (c == 2) {
                conn2ResumeAfter.set(payload.get("resume_after"));
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 11L), snap1));
                conn.sendTextFrame(eventFrameJson("stream-v2", cursor(AUTH_ID, 11L), cursor(AUTH_ID, 12L), snap2));
                conn.sendCloseFrame(1001);
                conn.tryReadClientCloseFrameWithCode(500, 1001);
            } else if (c == 3) {
                // Lagging voter sends regressed cursor (9 < 12): client MUST reject with protocol_error!
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 9L), snap1));
            } else {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 13L), snap2));
                try {
                    keepAlive.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        observedIndices.add(Long.valueOf(cursor.index()));
                        if (cursor.index() == 13L) {
                            reachedCursor13.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshotReasons.add(reason);
                    }
                });
                try {
                    Assert.assertTrue("watch must advance through 1001 reconnects and reject regression",
                            reachedCursor13.await(10, TimeUnit.SECONDS));
                    Assert.assertFalse("fresh attached watch must report isViewStale()==false", handle.isViewStale());
                    Assert.assertTrue("client must echo masked 1001 close", clientEchoed1001.await(5, TimeUnit.SECONDS));
                    Assert.assertNull("1001 reconnect must request fresh snapshot (resume_after=null)", conn2ResumeAfter.get());
                    Assert.assertTrue("must have opened >= 4 fresh TCP sockets", remotePorts.size() >= 4);
                    Assert.assertFalse("regressed cursor 9 must NEVER be delivered: " + observedIndices,
                            observedIndices.contains(Long.valueOf(9L)));
                    Assert.assertTrue("expected indices 10, 11, 12, 13: " + observedIndices,
                            observedIndices.containsAll(Arrays.asList(10L, 11L, 12L, 13L)));
                    Assert.assertEquals("only the regressed conn 3 should trigger protocol_error, not 1001 closes",
                            Collections.singletonList("protocol_error"), resnapshotReasons);
                } finally {
                    keepAlive.countDown();
                    handle.close();
                }
            }
        }

        // Part B: ResnapshotRequired -> HTTP 503 (retry_after_ms=150) -> attach WS WireErrorReply (retry_after_ms=350 > backoffMs=200)
        //         -> streaming WS WireErrorReply (retry_after_ms=150 > backoffMs=50) -> fresh snapshot (15).
        final AtomicInteger resnapConns = new AtomicInteger();
        final long[] resnapConnNanos = new long[5];
        final CountDownLatch reached15 = new CountDownLatch(1);
        final CountDownLatch keepAliveB = new CountDownLatch(1);
        final List<String> reasonsB = new CopyOnWriteArrayList<String>();
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int c = resnapConns.incrementAndGet();
            if (c <= 5) {
                resnapConnNanos[c - 1] = System.nanoTime();
            }
            Map<String, String> headers = conn.readUpgradeRequest();
            if (c == 2) {
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(150L));
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (c == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 10L), snap1));
                conn.sendTextFrame("{\"kind\":\"resnapshot_required\",\"reason\":\"quorum_lost\"}");
            } else if (c == 3) {
                // backoffMs is 200ms after conn1(50->100) and conn2(100->200), so use 350ms to distinguish from backoff!
                conn.sendTextFrame(wireErrorJson(reqId, "authority_unavailable", Long.valueOf(350L)));
            } else if (c == 4) {
                // Attach snapshot (resets backoffMs=50ms), then emit a streaming-phase WireErrorReply with retry_after_ms=150.
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 14L), snap1));
                conn.sendTextFrame(wireErrorJson(null, "authority_unavailable", Long.valueOf(150L)));
            } else {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 15L), snap2));
                try {
                    keepAliveB.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        if (cursor.index() == 15L) {
                            reached15.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        reasonsB.add(reason);
                    }
                });
                try {
                    Assert.assertTrue("watch must recover after ResnapshotRequired + 503 + attach/stream WS WireErrorReply retry_after_ms",
                            reached15.await(10, TimeUnit.SECONDS));
                    Assert.assertTrue("expected quorum_lost resnapshot reason: " + reasonsB, reasonsB.contains("quorum_lost"));
                    long gap503Ms = TimeUnit.NANOSECONDS.toMillis(resnapConnNanos[2] - resnapConnNanos[1]);
                    long gapAttachWsErrMs = TimeUnit.NANOSECONDS.toMillis(resnapConnNanos[3] - resnapConnNanos[2]);
                    long gapStreamWsErrMs = TimeUnit.NANOSECONDS.toMillis(resnapConnNanos[4] - resnapConnNanos[3]);
                    Assert.assertTrue("watch must honor HTTP 503 retry_after_ms=150, gap=" + gap503Ms + "ms", gap503Ms >= 130L);
                    Assert.assertTrue("watch must honor attach WS WireErrorReply retry_after_ms=350 (> backoff 200ms), gap=" + gapAttachWsErrMs + "ms", gapAttachWsErrMs >= 320L);
                    Assert.assertTrue("watch must honor stream WS WireErrorReply retry_after_ms=150 (> backoff 50ms), gap=" + gapStreamWsErrMs + "ms", gapStreamWsErrMs >= 130L);
                } finally {
                    keepAliveB.countDown();
                    handle.close();
                }
            }
        }

        // Part C: Repeated 1001 during attach past staleThresholdMillis=150ms MUST trigger isViewStale() and onViewStale().
        final CountDownLatch staleNotified = new CountDownLatch(1);
        final AtomicInteger attach1001Conns = new AtomicInteger();
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int c = attach1001Conns.incrementAndGet();
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (c == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
            }
            conn.sendCloseFrame(1001);
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port()
                            + ";discovery_tls_roots=" + caPath + ";discovery_stale_after_ms=150;"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }

                    @Override
                    public void onViewStale(long silenceMillis) {
                        staleNotified.countDown();
                    }
                });
                try {
                    Assert.assertTrue("repeated attach-phase 1001 past staleThresholdMillis must fire onViewStale",
                            staleNotified.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("WatchHandle.isViewStale() must become true", handle.isViewStale());
                } finally {
                    handle.close();
                }
            }
        }

        // Part C2: Silent peer (including attach-phase WS PINGs!) during attach after 1001 MUST trigger onViewStale
        //          promptly via attachSliceCap (< 700ms, discriminating against 1000ms default slice).
        for (final boolean sendAttachPings : new boolean[]{false, true}) {
            final CountDownLatch silentAttachStale = new CountDownLatch(1);
            final CountDownLatch silentAttachRelease = new CountDownLatch(1);
            final AtomicInteger silentAttachConns = new AtomicInteger();
            try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                int c = silentAttachConns.incrementAndGet();
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                if (c == 1) {
                    conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
                    conn.sendCloseFrame(1001);
                } else if (sendAttachPings) {
                    long pingEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
                    while (System.nanoTime() < pingEnd && silentAttachRelease.getCount() > 0) {
                        conn.sendFrame(0x9, new byte[]{1, 2});
                        try {
                            if (silentAttachRelease.await(20, TimeUnit.MILLISECONDS)) {
                                break;
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                } else {
                    try {
                        silentAttachRelease.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + LB_HOST + ":" + lb.port()
                                + ";discovery_tls_roots=" + caPath + ";discovery_stale_after_ms=150;"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                    long start = System.nanoTime();
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                            silentAttachStale.countDown();
                        }
                    });
                    try {
                        Assert.assertTrue("attach stall after 1001 (pings=" + sendAttachPings + ") must fire onViewStale promptly",
                                silentAttachStale.await(700, TimeUnit.MILLISECONDS));
                        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                        Assert.assertTrue("attachSliceCap must fire onViewStale < 700ms (pings=" + sendAttachPings + "), took " + elapsedMs + "ms",
                                elapsedMs < 700L);
                        Assert.assertTrue(handle.isViewStale());
                    } finally {
                        silentAttachRelease.countDown();
                        handle.close();
                    }
                }
            }
        }

        // Part C3: Pre-101 stall after 1001 (peer accepts TCP/TLS and withholds HTTP 101 headers past staleThresholdMillis=150ms,
        //          then responds with HTTP 503 OR abrupt EOF OR 101 + WireErrorReply):
        //          1) WatchHandle.isViewStale() MUST flip true during the stall (before release);
        //          2) On release, onViewStale() MUST fire BEFORE onResnapshotRequired() (never suppressed by resnapshotRequired=true!).
        for (final int releaseMode : new int[]{0, 1, 2}) { // 0=HTTP 503, 1=abrupt EOF, 2=101+WS WireErrorReply
            final CountDownLatch pre101Release = new CountDownLatch(1);
            final CountDownLatch pre101Conn2Entered = new CountDownLatch(1);
            final CountDownLatch pre101FirstSnap = new CountDownLatch(1);
            final CountDownLatch pre101OnStale = new CountDownLatch(1);
            final CountDownLatch pre101OnResnap = new CountDownLatch(1);
            final List<String> callbackOrder = new CopyOnWriteArrayList<String>();
            final AtomicInteger pre101Conns = new AtomicInteger();
            try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                int c = pre101Conns.incrementAndGet();
                Map<String, String> headers = conn.readUpgradeRequest();
                if (c == 1) {
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
                    conn.sendCloseFrame(1001);
                } else if (c == 2) {
                    pre101Conn2Entered.countDown();
                    try {
                        pre101Release.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    if (releaseMode == 0) {
                        conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(500L));
                    } else if (releaseMode == 1) {
                        // abrupt EOF -> Exception catch path
                    } else {
                        conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                        String reqId = extractRequestId(conn.readClientTextFrame());
                        conn.sendTextFrame(wireErrorJson(reqId, "authority_unavailable", Long.valueOf(500L)));
                    }
                } else {
                    conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(500L));
                }
            })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + LB_HOST + ":" + lb.port()
                                + ";discovery_tls_roots=" + caPath + ";discovery_stale_after_ms=150;"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            pre101FirstSnap.countDown();
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                            callbackOrder.add("resnapshot");
                            pre101OnResnap.countDown();
                        }

                        @Override
                        public void onViewStale(long silenceMillis) {
                            callbackOrder.add("stale");
                            pre101OnStale.countDown();
                        }
                    });
                    try {
                        Assert.assertTrue(pre101FirstSnap.await(5, TimeUnit.SECONDS));
                        Assert.assertTrue(pre101Conn2Entered.await(5, TimeUnit.SECONDS));
                        Thread.sleep(220L);
                        Assert.assertTrue("WatchHandle.isViewStale() must report true during pre-101 stall (mode=" + releaseMode + ")",
                                handle.isViewStale());
                        pre101Release.countDown();
                        Assert.assertTrue("onViewStale must fire on release (mode=" + releaseMode + ")",
                                pre101OnStale.await(3, TimeUnit.SECONDS));
                        Assert.assertTrue("onResnapshotRequired must fire on release (mode=" + releaseMode + ")",
                                pre101OnResnap.await(3, TimeUnit.SECONDS));
                        Assert.assertEquals("onViewStale must fire before onResnapshotRequired (mode=" + releaseMode + ")",
                                Arrays.asList("stale", "resnapshot"), callbackOrder);
                    } finally {
                        pre101Release.countDown();
                        handle.close();
                    }
                }
            }
        }

        // Part D: Tight-loop 1001 Going Away (including with duplicate event!), repeated 503/403 retry_after_ms=1,
        // non-retryable 403 retry_after_ms=5000 ignored, multi-endpoint watch rotation, and post-dwell backoff reset.
        final int target1001s = 4;
        final AtomicInteger spinConns = new AtomicInteger();
        final long[] spinNanos = new long[target1001s];
        final CountDownLatch sawAll1001s = new CountDownLatch(target1001s);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int idx = spinConns.getAndIncrement();
            if (idx < target1001s) {
                spinNanos[idx] = System.nanoTime();
                sawAll1001s.countDown();
            }
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
            // Also send an IGNORED_DUPLICATE event: must NOT reset consecutiveGracefulCloses!
            conn.sendTextFrame(eventFrameJson("stream-dup", cursor(AUTH_ID, 19L), cursor(AUTH_ID, 20L), snap1));
            conn.sendCloseFrame(1001);
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue(sawAll1001s.await(10, TimeUnit.SECONDS));
                    long totalGapMs = TimeUnit.NANOSECONDS.toMillis(spinNanos[3] - spinNanos[0]);
                    long thirdGapMs = TimeUnit.NANOSECONDS.toMillis(spinNanos[3] - spinNanos[2]);
                    Assert.assertTrue("tight 1001+duplicate loop must back off (total=" + totalGapMs + "ms, third=" + thirdGapMs + "ms)",
                            totalGapMs >= 120L && thirdGapMs >= 70L);
                } finally {
                    handle.close();
                }
            }
        }

        // Non-retryable HTTP 403 AND non-retryable WS WireErrorReply(not_authorized) carrying retry_after_ms=5000 must IGNORE it.
        final CountDownLatch sawTwo403s = new CountDownLatch(2);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            sawTwo403s.countDown();
            conn.readUpgradeRequest();
            conn.sendHttpJsonError(403, "Forbidden", "not_authorized", Long.valueOf(5_000L));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("HTTP 403 retry_after_ms=5000 must be ignored so 2nd attempt happens via ~50ms backoff",
                            sawTwo403s.await(1, TimeUnit.SECONDS));
                } finally {
                    handle.close();
                }
            }
        }

        // Non-retryable WS WireErrorReply(not_authorized, retry_after_ms=5000) MUST ignore hint in BOTH attach AND stream phases!
        for (final boolean streamPhase : new boolean[]{false, true}) {
            final CountDownLatch sawTwoWsNotAuth = new CountDownLatch(2);
            try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                sawTwoWsNotAuth.countDown();
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                if (streamPhase) {
                    conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
                    conn.sendTextFrame(wireErrorJson(null, "not_authorized", Long.valueOf(5_000L)));
                } else {
                    conn.sendTextFrame(wireErrorJson(reqId, "not_authorized", Long.valueOf(5_000L)));
                }
            })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Assert.assertTrue("WS WireErrorReply(not_authorized, streamPhase=" + streamPhase + ") must ignore retry_after_ms=5000",
                                sawTwoWsNotAuth.await(1, TimeUnit.SECONDS));
                    } finally {
                        handle.close();
                    }
                }
            }
        }

        // Multi-endpoint watch [ep0 (HTTP 503 OR attach WS WireErrorReply OR stream WS WireErrorReply retry_after_ms=5000), ep1 (healthy)] must rotate promptly (< 1.5s).
        for (final int ep0Mode : new int[]{0, 1, 2}) { // 0=HTTP 503, 1=attach WS WireErrorReply, 2=stream WS WireErrorReply
            final CountDownLatch ep1Attached = new CountDownLatch(1);
            final CountDownLatch ep1KeepAlive = new CountDownLatch(1);
            try (MockLbServer ep0 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                Map<String, String> headers = conn.readUpgradeRequest();
                if (ep0Mode == 0) {
                    conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(5_000L));
                    return;
                }
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                if (ep0Mode == 1) {
                    conn.sendTextFrame(wireErrorJson(reqId, "authority_unavailable", Long.valueOf(5_000L)));
                } else {
                    conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 20L), snap1));
                    conn.sendTextFrame(wireErrorJson(null, "authority_unavailable", Long.valueOf(5_000L)));
                }
            }); MockLbServer ep1 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                Map<String, String> headers = conn.readUpgradeRequest();
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 21L), snap1));
                try {
                    ep1KeepAlive.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=127.0.0.1:" + ep0.port() + ",127.0.0.1:" + ep1.port() + ";discovery_tls_roots=" + caPath + ";"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg)) {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            if (cursor.index() == 21L) {
                                ep1Attached.countDown();
                            }
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Assert.assertTrue("multi-endpoint watch (ep0Mode=" + ep0Mode + ") must rotate to ep1 without sleeping ep0's 5s hint",
                                ep1Attached.await(1_500L, TimeUnit.MILLISECONDS));
                    } finally {
                        ep1KeepAlive.countDown();
                        handle.close();
                    }
                }
            }
        }

        // Dwell reset regression test: 1001 -> several 503s (ratcheting backoff) -> healthy quiet attach dwelling >= 600ms
        // -> non-1001 EOF disconnect -> next reconnect MUST happen via reset 50ms backoff (< 400ms, NOT latched 800..2000ms!).
        final AtomicInteger dwellConns = new AtomicInteger();
        final AtomicLong conn6ClosedNanos = new AtomicLong();
        final AtomicLong conn7AcceptedNanos = new AtomicLong();
        final CountDownLatch conn7Reached = new CountDownLatch(1);
        final CountDownLatch dwellKeepAlive = new CountDownLatch(1);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int c = dwellConns.incrementAndGet();
            if (c == 7) {
                conn7AcceptedNanos.set(System.nanoTime());
                conn7Reached.countDown();
            }
            Map<String, String> headers = conn.readUpgradeRequest();
            if (c >= 2 && c <= 5) {
                // Ratchet backoffMs: 50 -> 100 -> 200 -> 400 -> 800ms.
                conn.sendRawHttp("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (c == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 25L), snap1));
                conn.sendCloseFrame(1001);
            } else if (c == 6) {
                // Quiet healthy attach with ZERO events for 650ms (> 500ms dwell threshold), then abrupt EOF!
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 25L), snap1));
                try {
                    Thread.sleep(650L);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                conn6ClosedNanos.set(System.nanoTime());
            } else {
                conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 25L), snap1));
                try {
                    dwellKeepAlive.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("conn 7 must reconnect after quiet dwell EOF", conn7Reached.await(10, TimeUnit.SECONDS));
                    long gapAfterDwellMs = TimeUnit.NANOSECONDS.toMillis(conn7AcceptedNanos.get() - conn6ClosedNanos.get());
                    Assert.assertTrue("backoffMs must reset to 50ms after >=500ms quiet dwell (gap was " + gapAfterDwellMs + "ms)",
                            gapAfterDwellMs < 400L);
                } finally {
                    dwellKeepAlive.countDown();
                    handle.close();
                }
            }
        }

        // Repeated HTTP 503 and HTTP 403 carrying retry_after_ms=1 must respect exponential backoff floor (<= 10 conns in 500ms).
        for (final int status : new int[]{503, 403}) {
            final AtomicInteger churnCount = new AtomicInteger();
            try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                churnCount.incrementAndGet();
                conn.readUpgradeRequest();
                conn.sendHttpJsonError(status, "Busy", status == 503 ? "authority_unavailable" : "not_authorized", Long.valueOf(1L));
            })) {
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Thread.sleep(500L);
                    } finally {
                        handle.close();
                    }
                    Assert.assertTrue("watch backoff floor must prevent churn for HTTP " + status + " retry_after_ms=1, got " + churnCount.get(),
                            churnCount.get() >= 2 && churnCount.get() <= 10);
                }
            }
        }

        // Part E: Huge u32::MAX retry_after_ms on watch is clamped to MAX_WATCH_RETRY_AFTER_MILLIS (5_000ms), not 49.7 days!
        final AtomicInteger clampedConns = new AtomicInteger();
        final CountDownLatch clampedAttached = new CountDownLatch(1);
        final CountDownLatch keepAliveE = new CountDownLatch(1);
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int c = clampedConns.incrementAndGet();
            Map<String, String> headers = conn.readUpgradeRequest();
            if (c == 1) {
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(0xFFFFFFFFL));
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(snapshotFrameJson(reqId, cursor(AUTH_ID, 30L), snap1));
            try {
                keepAliveE.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                long start = System.nanoTime();
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        if (cursor.index() == 30L) {
                            clampedAttached.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("watch must clamp u32::MAX retry_after_ms to 5s and reconnect",
                            clampedAttached.await(8, TimeUnit.SECONDS));
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Assert.assertTrue("expected ~5000ms clamped pause, got " + elapsedMs + "ms",
                            elapsedMs >= 4_500L && elapsedMs < 7_500L);
                } finally {
                    keepAliveE.countDown();
                    handle.close();
                }
            }
        }
    }

    @Test
    public void testEndToEndQuestDbPoolsSurviveSingleLb1001AndResnapshotPreservingWriteSafety() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("e2e-single-lb").toPath();
            CertAndKey ca = ManagedTestPki.createCa("e2e-ca");
            CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey p2Cert = ManagedTestPki.issueLeaf(ca, "p2", new String[]{"p2.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            SSLContext lbCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

            try (TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                    p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "us-east-1a", 100L, "metrics");
                 TestManagedQwpQueryServer p2 = new TestManagedQwpQueryServer(
                         p2Cert, "prod", NODE_P2, QwpEgressMsgKind.ROLE_PRIMARY, "us-east-1a", 200L, "metrics");
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "us-east-1a", 301L, "metrics")) {

                final ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal");
                final ManagedBinding b2 = makeBinding(NODE_P2, 2L, 2L, p2.getPort(), "p2.internal");
                p1.setExpectedBinding(b1.base64UrlBinding());
                p2.setExpectedBinding(b2.base64UrlBinding());

                final DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal", "us-east-1a", true);
                final DiscoveryServer sP2 = primary(NODE_P2, 2L, 2L, p2.getPort(), "p2.internal", "us-east-1a", true);
                final DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "us-east-1a", true);
                final DiscoverySnapshot snap1 = new DiscoverySnapshot(PrimaryProjection.active(b1), Arrays.asList(sP1, sR1));
                final DiscoverySnapshot snap2 = new DiscoverySnapshot(PrimaryProjection.active(b2), Arrays.asList(sP2, sR1));

                final AtomicReference<ManagedCursor> activeCursor = new AtomicReference<ManagedCursor>(cursor(AUTH_ID, 1L));
                final AtomicReference<DiscoverySnapshot> activeSnap = new AtomicReference<DiscoverySnapshot>(snap1);
                final AtomicInteger watchConnections = new AtomicInteger();
                final AtomicBoolean inject503OnNextWatch = new AtomicBoolean(false);
                final CountDownLatch trigger1001 = new CountDownLatch(1);
                final CountDownLatch triggerResnapshot = new CountDownLatch(1);
                final CountDownLatch watch2Attached = new CountDownLatch(1);
                final CountDownLatch watch3Attached = new CountDownLatch(1);
                final CountDownLatch shutdown = new CountDownLatch(1);

                try (MockLbServer lb = new MockLbServer(lbCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                    Map<String, String> headers = conn.readUpgradeRequest();
                    if (inject503OnNextWatch.compareAndSet(true, false)) {
                        conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(60L));
                        return;
                    }
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqJson = conn.readClientTextFrame();
                    String reqId = extractRequestId(reqJson);
                    if (!reqJson.contains("resume_after")) {
                        conn.sendTextFrame(lookupOkJson(reqId, activeCursor.get(), activeSnap.get()));
                        return;
                    }
                    int wc = watchConnections.incrementAndGet();
                    conn.sendTextFrame(snapshotFrameJson(reqId, activeCursor.get(), activeSnap.get()));
                    if (wc == 1) {
                        try {
                            if (trigger1001.await(10, TimeUnit.SECONDS)) {
                                conn.sendCloseFrame(1001);
                                conn.tryReadClientCloseFrameWithCode(500, 1001);
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    } else if (wc == 2) {
                        watch2Attached.countDown();
                        try {
                            if (triggerResnapshot.await(10, TimeUnit.SECONDS)) {
                                conn.sendTextFrame("{\"kind\":\"resnapshot_required\",\"reason\":\"voter_drain\"}");
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        watch3Attached.countDown();
                        try {
                            shutdown.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    }
                })) {
                    String cfg = "wss::discovery=127.0.0.1:" + lb.port()
                            + ";discovery_tls_roots=" + caPath
                            + ";tls_roots=" + caPath
                            + ";zone=us-east-1a;target=any;"
                            + "sender_pool_min=1;sender_pool_max=2;"
                            + "query_pool_min=2;query_pool_max=2;";

                    try (QuestDB db = QuestDB.connect(cfg)) {
                        try (Query q = db.borrowQuery()) {
                            Assert.assertEquals(301L, executePooledSingleLong(q, "SELECT 1"));
                        }
                        try (Sender s = db.borrowSender()) {
                            s.table("metrics").longColumn("v", 1L).at(1_000_000L, ChronoUnit.MICROS);
                            Assert.assertTrue(s.drain(5_000L));
                        }
                        Assert.assertEquals(1, p1.writeFramesReceived());
                        Assert.assertEquals(0, p2.writeFramesReceived());

                        // Trigger WS Close 1001 Going Away on single-LB discovery watch.
                        trigger1001.countDown();
                        Assert.assertTrue("watch must silently reconnect after 1001", watch2Attached.await(10, TimeUnit.SECONDS));

                        try (Query q = db.borrowQuery()) {
                            Assert.assertEquals(301L, executePooledSingleLong(q, "SELECT 1"));
                        }
                        Assert.assertFalse("1001 reconnect must not mark health degraded",
                                db.health().isAnyDiscoveryDegraded());
                        try (Sender s = db.borrowSender()) {
                            s.table("metrics").longColumn("v", 2L).at(2_000_000L, ChronoUnit.MICROS);
                            Assert.assertTrue(s.drain(5_000L));
                        }
                        Assert.assertEquals(2, p1.writeFramesReceived());

                        // Publish epoch-2 primary P2, inject transient 503 on reconnect, and send ResnapshotRequired.
                        activeCursor.set(cursor(AUTH_ID, 2L));
                        activeSnap.set(snap2);
                        inject503OnNextWatch.set(true);
                        triggerResnapshot.countDown();
                        Assert.assertTrue("watch must reconnect after ResnapshotRequired + 503",
                                watch3Attached.await(10, TimeUnit.SECONDS));

                        try (Query q = db.borrowQuery()) {
                            Assert.assertEquals(301L, executePooledSingleLong(q, "SELECT 1"));
                        }
                        p1.disconnectAll();
                        try (Sender s = db.borrowSender()) {
                            s.table("metrics").longColumn("v", 3L).at(3_000_000L, ChronoUnit.MICROS);
                            Assert.assertTrue(s.drain(5_000L));
                        }
                        Assert.assertTrue("epoch-2 write must reach P2 with verified X-QWP-Managed-Binding & durable ACK",
                                p2.writeFramesReceived() >= 1);
                    } finally {
                        trigger1001.countDown();
                        triggerResnapshot.countDown();
                        shutdown.countDown();
                    }
                }
            }
        });
    }

    @Test
    public void testPlannedUpgradeCapsOptInInfoLoggingTightReconnectAndFastResume() throws Exception {
        Path dir = tmp.newFolder("planned-upgrade-caps").toPath();
        CertAndKey ca = ManagedTestPki.createCa("planned-upgrade-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding bindingGen2 = makeBinding(NODE_P1, 2L, 2L, 9443, "p1.internal");
        final DiscoveryServer replicaR1 = replica(NODE_R1, 1L, 1L, 9444, "r1.internal", "us-east-1a", true);
        final DiscoverySnapshot plannedSnap = DiscoverySnapshot.noActive(
                PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(replicaR1));
        final DiscoverySnapshot activeSnap = new DiscoverySnapshot(
                PrimaryProjection.active(bindingGen2),
                Arrays.asList(primary(NODE_P1, 2L, 2L, 9443, "p1.internal", "us-east-1a", true), replicaR1));
        final ManagedCursor c1 = cursor(AUTH_ID, 10L);
        final ManagedCursor c2 = cursor(AUTH_ID, 11L);

        final List<String> seenTargets = new CopyOnWriteArrayList<String>();
        final AtomicInteger watchConns = new AtomicInteger();
        final List<Long> watchConnNanos = new CopyOnWriteArrayList<Long>();
        final AtomicBoolean publishActiveNow = new AtomicBoolean(false);
        final CountDownLatch afterConn4 = new CountDownLatch(1);
        final AtomicLong activePublishedNanos = new AtomicLong();
        final AtomicLong activeObservedNanos = new AtomicLong();
        final CountDownLatch activeObserved = new CountDownLatch(1);
        final CountDownLatch plannedObserved = new CountDownLatch(1);
        final CountDownLatch releaseWatch = new CountDownLatch(1);

        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            seenTargets.add(conn.requestTarget());
            if (!"/v1/discovery?caps=planned_upgrade".equals(conn.requestTarget())) {
                conn.sendHttpJsonError(400, "Bad Request", "invalid_message", null);
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            if (!reqJson.contains("resume_after")) {
                conn.sendTextFrame(lookupOkJson(reqId, c1, plannedSnap));
                return;
            }
            int connNo = watchConns.incrementAndGet();
            watchConnNanos.add(Long.valueOf(System.nanoTime()));
            if (connNo == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c1, plannedSnap));
                // Drop watch stream immediately after delivering planned_upgrade so watch reconnect cadence is exercised.
                conn.sendCloseFrame(1011);
                return;
            }
            if (!publishActiveNow.get()) {
                // Simulate brief unavailable replies during planned upgrade window so 200ms +/- 50ms cadence repeats.
                conn.sendTextFrame(lookupUnavailableJson(reqId, "authority_unavailable"));
                if (connNo == 4) {
                    // Publish Active right as attempt 4 closes (BEFORE attempt 5 sleeps/reconnects) so resumeMs
                    // genuinely measures the full post-publication reconnect+delivery latency without Thread.sleep races!
                    activePublishedNanos.set(System.nanoTime());
                    publishActiveNow.set(true);
                    afterConn4.countDown();
                }
                return;
            }
            conn.sendTextFrame(snapshotFrameJson(reqId, c2, activeSnap));
            try {
                releaseWatch.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                // 1. lookupFresh sends ?caps=planned_upgrade and decodes NoActive { reason: "planned_upgrade" }.
                ManagedDiscoveryClient.LookupResult lookup = client.lookupFresh(5_000L);
                Assert.assertTrue("lookup must succeed with NoActive planned_upgrade, got " + lookup, lookup.isOk());
                Assert.assertTrue(lookup.isNoActive());
                Assert.assertTrue(lookup.isPlannedUpgrade());
                Assert.assertEquals(PrimaryProjection.REASON_PLANNED_UPGRADE, lookup.reason());
                Assert.assertEquals("/v1/discovery?caps=planned_upgrade", seenTargets.get(0));

                // 2. Watch receives planned_upgrade at INFO level (zero ERROR/WARN), reconnects at 200ms +/- 50ms,
                //    and resumes Active within < 300ms of publication (measured BEFORE the next reconnect arrives).
                List<ILoggingEvent> logs = TestUtils.captureLog(CoordinatorDiscoveryClient.class, Level.INFO, () -> {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                            if (s.isPlannedUpgrade()) {
                                plannedObserved.countDown();
                            } else if (s.primary().isActive() && c.equals(c2)) {
                                activeObservedNanos.set(System.nanoTime());
                                activeObserved.countDown();
                            }
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Assert.assertTrue("planned_upgrade snapshot must be delivered", plannedObserved.await(5, TimeUnit.SECONDS));
                        Assert.assertTrue("expected 4 watch reconnect attempts", afterConn4.await(5, TimeUnit.SECONDS));
                        Assert.assertTrue("active snapshot must resume promptly", activeObserved.await(5, TimeUnit.SECONDS));
                    } finally {
                        releaseWatch.countDown();
                        handle.close();
                    }
                });

                boolean sawPlannedInfo = false;
                boolean sawRestoredInfo = false;
                for (ILoggingEvent ev : logs) {
                    Assert.assertNotEquals("must never emit ERROR during planned_upgrade: " + ev.getFormattedMessage(),
                            Level.ERROR, ev.getLevel());
                    Assert.assertNotEquals("must never emit WARN during planned_upgrade: " + ev.getFormattedMessage(),
                            Level.WARN, ev.getLevel());
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned_upgrade")) {
                        sawPlannedInfo = true;
                    }
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("active primary restored")) {
                        sawRestoredInfo = true;
                    }
                }
                Assert.assertTrue("expected INFO log on planned_upgrade entry", sawPlannedInfo);
                Assert.assertTrue("expected INFO log when active primary restored", sawRestoredInfo);

                // Verify every handshake sent ?caps=planned_upgrade.
                Assert.assertTrue(seenTargets.size() >= 6);
                for (String target : seenTargets) {
                    Assert.assertEquals("/v1/discovery?caps=planned_upgrade", target);
                }

                // Verify inter-attempt reconnect cadence stayed tight (~200ms +/- 50ms, never ramping to 400..2000ms).
                Assert.assertTrue("expected >= 5 watch connections, got " + watchConnNanos.size(), watchConnNanos.size() >= 5);
                for (int i = 1; i < 5; i++) {
                    long gapMs = TimeUnit.NANOSECONDS.toMillis(watchConnNanos.get(i).longValue() - watchConnNanos.get(i - 1).longValue());
                    Assert.assertTrue("reconnect gap " + i + " must be >= 130ms (200ms +/- 50ms), got " + gapMs + "ms", gapMs >= 130L);
                    Assert.assertTrue("reconnect gap " + i + " must stay tight (< 380ms), got " + gapMs + "ms", gapMs < 380L);
                }
                long resumeMs = TimeUnit.NANOSECONDS.toMillis(activeObservedNanos.get() - activePublishedNanos.get());
                Assert.assertTrue("expected tight reconnect resume (< 380ms including 200ms +/- 50ms sleep + TLS), got " + resumeMs + "ms",
                        resumeMs < 380L);
            }
        }
    }

    @Test
    public void testPreWaveU400FallbackOnLookupWatchAndMultiIpDns() throws Exception {
        Path dir = tmp.newFolder("pre-wave-u-400-fallback").toPath();
        CertAndKey ca = ManagedTestPki.createCa("pre-wave-u-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final DiscoverySnapshot activeSnap = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor c1 = cursor(AUTH_ID, 4L);

        final List<String> receivedTargets = new CopyOnWriteArrayList<String>();
        final Set<Integer> remotePorts = Collections.newSetFromMap(new ConcurrentHashMap<Integer, Boolean>());
        final CountDownLatch releaseWatch = new CountDownLatch(1);

        try (MockLbServer legacyLb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            String target = conn.requestTarget();
            receivedTargets.add(target);
            remotePorts.add(Integer.valueOf(conn.socket.getPort()));
            if (target.contains("?")) {
                // Pre-Wave-U coordinator rejects query params on /v1/discovery with 400 invalid_message.
                conn.sendHttpJsonError(400, "Bad Request", "invalid_message", null);
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            if (reqJson.contains("resume_after")) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c1, activeSnap));
                try {
                    releaseWatch.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            } else {
                conn.sendTextFrame(lookupOkJson(reqId, c1, activeSnap));
            }
        })) {
            final InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
            final InetAddress ipv6 = InetAddress.getByName("::1");
            final List<InetAddress> dialedIps = new CopyOnWriteArrayList<InetAddress>();
            CoordinatorDiscoveryClient.HostResolver resolver = host -> new InetAddress[]{ipv6, ipv4};
            CoordinatorDiscoveryClient.SocketConnector connector = (socket, endpoint, timeoutMs) -> {
                dialedIps.add(endpoint.getAddress());
                if (ipv6.equals(endpoint.getAddress())) {
                    throw new ConnectException("Connection refused");
                }
                socket.connect(endpoint, timeoutMs);
            };

            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + legacyLb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, resolver, connector)) {
                // 1. lookupFresh falls back from /v1/discovery?caps=planned_upgrade -> /v1/discovery on a fresh TCP socket,
                //    skipping dead ::1 on the fallback dial!
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertTrue("pre-Wave-U fallback lookup must succeed, got " + res, res.isActive());
                Assert.assertEquals(binding, res.binding());
                Assert.assertEquals(Arrays.asList("/v1/discovery?caps=planned_upgrade", "/v1/discovery"), receivedTargets);
                Assert.assertEquals("fallback must open a fresh TCP socket", 2, remotePorts.size());
                Assert.assertEquals("fallback must dial the live IPv4 directly without retrying dead IPv6",
                        Arrays.asList(ipv6, ipv4, ipv4), dialedIps);
                assertActiveLookupTrackingEmpty(client);

                // 2. watch() also falls back cleanly on 400 and delivers the snapshot.
                receivedTargets.clear();
                CountDownLatch attached = new CountDownLatch(1);
                AtomicReference<DiscoverySnapshot> watchSnap = new AtomicReference<DiscoverySnapshot>();
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        watchSnap.set(s);
                        attached.countDown();
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("watch must attach via pre-Wave-U fallback", attached.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(activeSnap, watchSnap.get());
                    Assert.assertEquals(Arrays.asList("/v1/discovery?caps=planned_upgrade", "/v1/discovery"), receivedTargets);
                } finally {
                    releaseWatch.countDown();
                    handle.close();
                }
            }
        }
    }

    @Test
    public void testForwardCompatUnknownNoActiveReasonKeepsDiscoveryStreamAlive() throws Exception {
        Path dir = tmp.newFolder("forward-compat-reason").toPath();
        CertAndKey ca = ManagedTestPki.createCa("fwd-compat-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 2L, 2L, 9443, "p1.internal");
        final DiscoveryServer replicaR1 = replica(NODE_R1, 1L, 1L, 9444, "r1.internal", "us-east-1a", true);
        final DiscoverySnapshot activeSnap = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Arrays.asList(primary(NODE_P1, 2L, 2L, 9443, "p1.internal", "us-east-1a", true), replicaR1)
        );
        final ManagedCursor c1 = cursor(AUTH_ID, 20L);
        final ManagedCursor c2 = cursor(AUTH_ID, 21L);
        final ManagedCursor c3 = cursor(AUTH_ID, 22L);
        final ManagedCursor c4 = cursor(AUTH_ID, 23L);
        final CountDownLatch releaseWatch = new CountDownLatch(1);
        final AtomicInteger watchAccepted = new AtomicInteger();

        // Build raw wire JSON directly to guarantee unknown reasons never depend on client-side serialization.
        final String futureReasonSnapJson = "{\"primary\":{\"outcome\":\"no_active\",\"reason\":\"future_reason\"},\"servers\":[]}";
        final String weirdReasonSnapJson = "{\"primary\":{\"outcome\":\"no_active\",\"reason\":\"Future-Reason-99\"},\"servers\":[]}";

        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqJson = conn.readClientTextFrame();
            String reqId = extractRequestId(reqJson);
            if (!reqJson.contains("resume_after")) {
                String reply = "{\"format\":\"mc/1\",\"request_id\":\"" + reqId
                        + "\",\"outcome\":\"ok\",\"cursor\":" + StrictMc1Json.encodeCanonical(c1.toJsonMap())
                        + ",\"projection\":" + futureReasonSnapJson + ",\"reason\":\"none\"}";
                conn.sendTextFrame(reply);
                return;
            }
            watchAccepted.incrementAndGet();
            String snapFrame = "{\"format\":\"mc/1\",\"request_id\":\"" + reqId
                    + "\",\"kind\":\"snapshot\",\"cursor\":" + StrictMc1Json.encodeCanonical(c1.toJsonMap())
                    + ",\"projection\":" + futureReasonSnapJson + "}";
            conn.sendTextFrame(snapFrame);
            String ev2 = "{\"kind\":\"event\",\"stream_id\":\"fwd-stream\",\"previous_cursor\":"
                    + StrictMc1Json.encodeCanonical(c1.toJsonMap())
                    + ",\"cursor\":" + StrictMc1Json.encodeCanonical(c2.toJsonMap())
                    + ",\"payload\":" + weirdReasonSnapJson + "}";
            conn.sendTextFrame(ev2);
            conn.sendTextFrame(eventFrameJson(
                    "fwd-stream",
                    c2,
                    c3,
                    DiscoverySnapshot.noActive(PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(replicaR1))
            ));
            conn.sendTextFrame(eventFrameJson("fwd-stream", c3, c4, activeSnap));
            try {
                releaseWatch.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult lookup = client.lookupFresh(5_000L);
                Assert.assertTrue("lookup with unknown future_reason must succeed, got " + lookup, lookup.isOk());
                Assert.assertTrue(lookup.isNoActive());
                Assert.assertEquals("future_reason", lookup.reason());
                Assert.assertFalse(lookup.isPlannedUpgrade());

                final List<String> observedReasons = new CopyOnWriteArrayList<String>();
                final AtomicInteger resnapshots = new AtomicInteger();
                final CountDownLatch allFour = new CountDownLatch(4);
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        observedReasons.add(s.primary().kind() + ":" + s.primary().reason());
                        allFour.countDown();
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                        resnapshots.incrementAndGet();
                    }
                });
                try {
                    Assert.assertTrue("all 4 frames must be delivered on one stream", allFour.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(0, resnapshots.get());
                    Assert.assertEquals("stream must not tear down on unknown reason codes", 1, watchAccepted.get());
                    Assert.assertEquals(
                            Arrays.asList("NO_ACTIVE:future_reason", "NO_ACTIVE:malformed_code", "NO_ACTIVE:planned_upgrade", "ACTIVE:none"),
                            observedReasons
                    );
                } finally {
                    releaseWatch.countDown();
                    handle.close();
                }
            }
        }
    }

    @Test
    public void testPreWaveU400FallbackDeadlineExpiryReturnsTimeoutPreservesShareBudgetAndHonorsClose() throws Exception {
        Path dir = tmp.newFolder("pre-wave-u-400-deadline-share").toPath();
        CertAndKey ca = ManagedTestPki.createCa("pre-wave-u-deadline-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding binding = makeBinding(NODE_P1, 3L, 3L, 9443, "p1.internal");
        final DiscoverySnapshot activeSnap = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primary(NODE_P1, 3L, 3L, 9443, "p1.internal", "us-east-1a", true))
        );
        final ManagedCursor c1 = cursor(AUTH_ID, 30L);

        // Part A: when the upgrade deadline expires before fallback can run, return UNAVAILABLE(request_timeout),
        // NEVER REFUSED(invalid_message)!
        final AtomicLong clockA = new AtomicLong(1_000_000_000L);
        try (MockLbServer slowLegacy = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            conn.readUpgradeRequest();
            // Advance fake clock past the 5_000ms lookup deadline before sending 400.
            clockA.addAndGet(TimeUnit.MILLISECONDS.toNanos(5_500L));
            conn.sendHttpJsonError(400, "Bad Request", "invalid_message", null);
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + slowLegacy.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, clockA::get, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertTrue("expired pre-Wave-U fallback must be UNAVAILABLE, not REFUSED: " + res, res.isUnavailable());
                Assert.assertFalse("must never return REFUSED on our own injected ?caps= 400", res.isRefused());
                Assert.assertEquals("request_timeout", res.reason());
                Assert.assertTrue("expected SocketTimeoutException cause, got " + res.failureCause(),
                        res.failureCause() instanceof SocketTimeoutException);
                Assert.assertEquals("must not open fallback connection after deadline expired", 1, slowLegacy.acceptedCount());
                assertActiveLookupTrackingEmpty(client);
            }
        }

        // Part B: 2-endpoint lookup preserves base 3-share budget (fallback shares attempt 1's frozen upgrade deadline)
        // so coord0 cannot starve coord1! Record the actual connect timeout passed to SocketConnector on coord0's
        // fallback attempt: with frozen fallbackDeadline it MUST be 6_000ms (16s - 10s), whereas recomputing
        // shareDeadlineNanos (C2 bug) would hand it 11_000ms ((32s - 10s) / 2)!
        final AtomicLong clockB = new AtomicLong(1_000_000_000L);
        final AtomicInteger coord0Calls = new AtomicInteger();
        final List<Integer> coord0DialTimeoutsMs = new CopyOnWriteArrayList<Integer>();
        final AtomicLong coord1RemainingMsAtStart = new AtomicLong(-1L);
        final long lookupStartNanosB = clockB.get();
        final long totalBudgetMsB = 32_000L;
        try (MockLbServer coord0 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int call = coord0Calls.incrementAndGet();
            conn.readUpgradeRequest();
            if (call == 1) {
                // Consume 10s of coord0's 16s upgrade share, then send 400. Fallback MUST share the same
                // frozen 16s upgrade deadline (leaving 6s, NOT granting a fresh 11s share!).
                clockB.addAndGet(TimeUnit.MILLISECONDS.toNanos(10_000L));
                conn.sendHttpJsonError(400, "Bad Request", "invalid_message", null);
            } else {
                // Fallback arrives: consume remaining 6s of coord0's frozen upgrade deadline and return 503.
                clockB.addAndGet(TimeUnit.MILLISECONDS.toNanos(6_000L));
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", null);
            }
        });
             MockLbServer coord1 = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
                 long elapsedMs = TimeUnit.NANOSECONDS.toMillis(clockB.get() - lookupStartNanosB);
                 coord1RemainingMsAtStart.set(totalBudgetMsB - elapsedMs);
                 Map<String, String> headers = conn.readUpgradeRequest();
                 conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                 String reqId = extractRequestId(conn.readClientTextFrame());
                 conn.sendTextFrame(lookupOkJson(reqId, c1, activeSnap));
             })) {
            final int coord0Port = coord0.port();
            CoordinatorDiscoveryClient.SocketConnector recordingConnector = (socket, endpoint, timeoutMs) -> {
                if (endpoint.getPort() == coord0Port) {
                    coord0DialTimeoutsMs.add(Integer.valueOf(timeoutMs));
                }
                socket.connect(endpoint, timeoutMs);
            };
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + coord0.port() + "," + LB_HOST + ":" + coord1.port()
                            + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, clockB::get, fixedResolver(LB_HOST, "127.0.0.1"), recordingConnector)) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(totalBudgetMsB);
                Assert.assertTrue("coord1 must succeed with remaining budget, got " + res, res.isActive());
                Assert.assertEquals(2, coord0Calls.get());
                Assert.assertEquals("coord0 must record initial + fallback dial timeouts", 2, coord0DialTimeoutsMs.size());
                Assert.assertEquals("initial dial gets first 16s share", 16_000, coord0DialTimeoutsMs.get(0).intValue());
                Assert.assertEquals("fallback dial must reuse frozen 16s upgrade deadline (6s left, NOT recomputed 11s share)",
                        6_000, coord0DialTimeoutsMs.get(1).intValue());
                Assert.assertTrue("coord1 must retain >= 16000ms budget (got " + coord1RemainingMsAtStart.get() + "ms)",
                        coord1RemainingMsAtStart.get() >= 16_000L);
                assertActiveLookupTrackingEmpty(client);
            }
        }

        // Part C: closing client during 400 response prevents opening a fallback socket.
        final AtomicReference<CoordinatorDiscoveryClient> clientRef = new AtomicReference<CoordinatorDiscoveryClient>();
        try (MockLbServer closingLegacy = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            conn.readUpgradeRequest();
            CoordinatorDiscoveryClient c = clientRef.get();
            if (c != null) {
                c.close();
            }
            conn.sendHttpJsonError(400, "Bad Request", "invalid_message", null);
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + closingLegacy.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"));
            clientRef.set(client);
            try {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertTrue(res.isUnavailable());
                Assert.assertEquals("must not dial fallback after client.close()", 1, closingLegacy.acceptedCount());
            } finally {
                client.close();
            }
        }
    }

    @Test
    public void testWatchPlannedUpgradeStreamLoggingNoResnapshotSpamBackoffGuardsAnd30sExpiry() throws Exception {
        Path dir = tmp.newFolder("watch-planned-upgrade-guards").toPath();
        CertAndKey ca = ManagedTestPki.createCa("watch-guards-ca");
        CertAndKey lbCert = ManagedTestPki.issueLeaf(ca, "coord-lb", new String[]{LB_HOST}, null, new String[]{"127.0.0.1"});
        Path caPath = ca.writeCert(dir, "ca.pem");
        SSLContext serverCtx = TestC5DiscoveryServer.buildServerSslContext(lbCert, null);

        final ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, 9443, "p1.internal");
        final ManagedBinding b2 = makeBinding(NODE_P1, 2L, 2L, 9443, "p1.internal");
        final DiscoveryServer r1 = replica(NODE_R1, 1L, 1L, 9444, "r1.internal", "us-east-1a", true);
        final DiscoverySnapshot active1 = new DiscoverySnapshot(
                PrimaryProjection.active(b1),
                Arrays.asList(primary(NODE_P1, 1L, 1L, 9443, "p1.internal", "us-east-1a", true), r1));
        final DiscoverySnapshot plannedSnap = DiscoverySnapshot.noActive(
                PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(r1));
        final DiscoverySnapshot active2 = new DiscoverySnapshot(
                PrimaryProjection.active(b2),
                Arrays.asList(primary(NODE_P1, 2L, 2L, 9443, "p1.internal", "us-east-1a", true), r1));
        final ManagedCursor c1 = cursor(AUTH_ID, 40L);
        final ManagedCursor c2 = cursor(AUTH_ID, 41L);
        final ManagedCursor c3 = cursor(AUTH_ID, 42L);

        // Part 1: Stream event planned_upgrade -> non-1001 resnapshot reattaches (NO duplicate INFO!) ->
        //         two 1001 graceful closes -> single-LB 503 Retry-After floor -> stream event Active restore!
        final AtomicInteger step = new AtomicInteger();
        final List<Long> connNanos = new CopyOnWriteArrayList<Long>();
        final CountDownLatch restored = new CountDownLatch(1);
        final CountDownLatch release1 = new CountDownLatch(1);

        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int n = step.incrementAndGet();
            connNanos.add(Long.valueOf(System.nanoTime()));
            Map<String, String> headers = conn.readUpgradeRequest();
            if (n == 5) {
                // Single-LB 503 with Retry-After: 1s during planned_upgrade must honor Retry-After floor!
                conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(1_000L));
                return;
            }
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (n == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c1, active1));
                conn.sendTextFrame(eventFrameJson("s1", c1, c2, plannedSnap));
                // Non-1001 disconnect triggers resnapshot while in planned_upgrade.
                conn.sendCloseFrame(1011);
            } else if (n == 2) {
                // Reattach still in planned_upgrade: must NOT log a duplicate INFO!
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                // First graceful 1001 close -> immediate 1..20ms reconnect.
                conn.sendCloseFrame(1001);
            } else if (n == 3) {
                // Second graceful 1001 close -> consecutiveGracefulCloses >= 2 uses 200ms +/- 50ms!
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                conn.sendCloseFrame(1001);
            } else if (n == 4) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                conn.sendCloseFrame(1011);
            } else if (n == 6) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                conn.sendTextFrame(eventFrameJson("s2", c2, c3, active2));
                try {
                    release1.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                List<ILoggingEvent> logs = TestUtils.captureLog(CoordinatorDiscoveryClient.class, Level.INFO, () -> {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                            if (c.equals(c3) && s.primary().isActive()) {
                                restored.countDown();
                            }
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Assert.assertTrue("watch must reach Active(c3)", restored.await(10, TimeUnit.SECONDS));
                    } finally {
                        release1.countDown();
                        handle.close();
                    }
                });

                int plannedInfoCount = 0;
                int restoredInfoCount = 0;
                for (ILoggingEvent ev : logs) {
                    Assert.assertNotEquals("no ERROR allowed: " + ev.getFormattedMessage(), Level.ERROR, ev.getLevel());
                    Assert.assertNotEquals("no WARN allowed: " + ev.getFormattedMessage(), Level.WARN, ev.getLevel());
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                        plannedInfoCount++;
                    }
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("active primary restored")) {
                        restoredInfoCount++;
                    }
                }
                Assert.assertEquals("planned_upgrade INFO must fire ONCE (no spam across resnapshot reattaches)", 1, plannedInfoCount);
                Assert.assertEquals("active primary restored INFO must fire ONCE on stream event", 1, restoredInfoCount);

                Assert.assertTrue("expected 6 connections, got " + connNanos.size(), connNanos.size() >= 6);
                long afterFirst1001Ms = TimeUnit.NANOSECONDS.toMillis(connNanos.get(2).longValue() - connNanos.get(1).longValue());
                long afterSecond1001Ms = TimeUnit.NANOSECONDS.toMillis(connNanos.get(3).longValue() - connNanos.get(2).longValue());
                long afterRetryAfterMs = TimeUnit.NANOSECONDS.toMillis(connNanos.get(5).longValue() - connNanos.get(4).longValue());
                Assert.assertTrue("1st 1001 must reconnect promptly (< 130ms), got " + afterFirst1001Ms + "ms", afterFirst1001Ms < 130L);
                Assert.assertTrue("2nd 1001 must use 200ms +/- 50ms (>= 130ms), got " + afterSecond1001Ms + "ms", afterSecond1001Ms >= 130L);
                Assert.assertTrue("Retry-After: 1 must floor pause >= 950ms, got " + afterRetryAfterMs + "ms", afterRetryAfterMs >= 950L);
            }
        }

        // Part 2: HTTP 403 refusal during planned_upgrade MUST use exponential backoff (not hammer at 200ms).
        final AtomicInteger authStep = new AtomicInteger();
        final List<Long> authConnNanos = new CopyOnWriteArrayList<Long>();
        final CountDownLatch reached6 = new CountDownLatch(1);
        try (MockLbServer authLb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int n = authStep.incrementAndGet();
            authConnNanos.add(Long.valueOf(System.nanoTime()));
            Map<String, String> headers = conn.readUpgradeRequest();
            if (n == 1) {
                conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                String reqId = extractRequestId(conn.readClientTextFrame());
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                conn.sendCloseFrame(1011);
                return;
            }
            conn.sendHttpJsonError(403, "Forbidden", "not_authorized", null);
            if (n >= 6) {
                reached6.countDown();
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + authLb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("expected 6 attempts", reached6.await(10, TimeUnit.SECONDS));
                } finally {
                    handle.close();
                }
                // Attempts 2..6 are 403s: sleeps after 2,3,4,5 are 50 -> 100 -> 200 -> 400ms (attempt 6 - attempt 5 >= 350ms, NOT 200ms!).
                long gap5To6Ms = TimeUnit.NANOSECONDS.toMillis(authConnNanos.get(5).longValue() - authConnNanos.get(4).longValue());
                Assert.assertTrue("403 refusal during planned_upgrade must escalate backoff (>= 350ms), got " + gap5To6Ms + "ms",
                        gap5To6Ms >= 350L);
            }
        }

        // Part 3: Watch 30s planned_upgrade window expiry reverts to exponential backoff via injectable nanoClock.
        final AtomicLong fakeWatchClock = new AtomicLong(1_000_000_000L);
        final AtomicInteger expStep = new AtomicInteger();
        final List<Long> expConnNanos = new CopyOnWriteArrayList<Long>();
        final CountDownLatch plannedDelivered = new CountDownLatch(1);
        final CountDownLatch reachedExp5 = new CountDownLatch(1);
        try (MockLbServer expLb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int n = expStep.incrementAndGet();
            expConnNanos.add(Long.valueOf(System.nanoTime()));
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            if (n == 1) {
                conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                // Wait until client has recorded plannedUpgradeWindowStartNanos at t=1s before jumping clock +31s!
                try {
                    plannedDelivered.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                fakeWatchClock.addAndGet(TimeUnit.SECONDS.toNanos(31L));
                conn.sendCloseFrame(1011);
                return;
            }
            conn.sendTextFrame(lookupUnavailableJson(reqId, "authority_unavailable"));
            if (n >= 5) {
                reachedExp5.countDown();
            }
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + expLb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                    cfg, fakeWatchClock::get, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        if (s.isPlannedUpgrade()) {
                            plannedDelivered.countDown();
                        }
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("expected 5 attempts after 30s expiry", reachedExp5.await(10, TimeUnit.SECONDS));
                } finally {
                    handle.close();
                }
                // After 30s expiry: backoff escalates 50 -> 100 -> 200 -> 400ms (attempt 5 - attempt 4 >= 350ms!).
                long gap4To5Ms = TimeUnit.NANOSECONDS.toMillis(expConnNanos.get(4).longValue() - expConnNanos.get(3).longValue());
                Assert.assertTrue("after 30s window expiry watch must revert to exponential backoff (>= 350ms), got " + gap4To5Ms + "ms",
                        gap4To5Ms >= 350L);
            }
        }

        // Part 4 (T4): HTTP 429, pre-attach ManagedProtocolException, multi-endpoint 503 + Retry-After,
        // WS attach REFUSED frame, valid mc/1 WS stream error frame (rate_limited), valid mc/1
        // WS attach error frame (rate_limited), and post-attach stream ManagedProtocolException during
        // planned_upgrade MUST all suppress tight 200ms cadence and escalate exponential backoff!
        for (int mode = 0; mode < 7; mode++) {
            final int testMode = mode;
            final AtomicInteger mStep = new AtomicInteger();
            final List<Long> mConnNanos = new CopyOnWriteArrayList<Long>();
            final List<String> resnapshotReasons = new CopyOnWriteArrayList<String>();
            final CountDownLatch reached6M = new CountDownLatch(1);
            LbHandler mHandler = conn -> {
                int n = mStep.incrementAndGet();
                mConnNanos.add(Long.valueOf(System.nanoTime()));
                Map<String, String> headers = conn.readUpgradeRequest();
                if (n == 1) {
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                    // Modes 3 and 5 fail inside handleAttachFrame (never reaching if (attached)), so they use
                    // graceful 1001 close on attempt 1 to keep resnapshotNotified=false until attach refusal/error.
                    // Mode 4 uses 1011 (leaving consecutiveGracefulCloses==0) so it verifies exponential backoff
                    // escalation on attach-then-stream rate_limited without relying on graceful-close dwell state!
                    conn.sendCloseFrame((testMode == 3 || testMode == 5) ? 1001 : 1011);
                    return;
                }
                if (testMode == 0) {
                    // HTTP 429 rate_limited (single endpoint with no Retry-After -> exponential backoff, NOT 200ms!).
                    conn.sendHttpJsonError(429, "Too Many Requests", "rate_limited", null);
                } else if (testMode == 1) {
                    // Protocol violation (invalid JSON frame on attach -> ManagedProtocolException -> exponential backoff).
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    conn.readClientTextFrame();
                    conn.sendTextFrame("{\"format\":\"mc/1\",\"kind\":\"bogus_kind\"}");
                } else if (testMode == 2) {
                    // Multi-endpoint 503 with Retry-After: 2000ms -> must suppress 200ms cadence and escalate backoff.
                    conn.sendHttpJsonError(503, "Service Unavailable", "authority_unavailable", Long.valueOf(2_000L));
                } else if (testMode == 3) {
                    // WS attach REFUSED outcome frame -> must suppress 200ms cadence and escalate backoff.
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame("{\"format\":\"mc/1\",\"request_id\":\"" + reqId
                            + "\",\"outcome\":\"refused\",\"cursor\":null,\"projection\":null,\"reason\":\"not_authorized\"}");
                } else if (testMode == 4) {
                    // Valid mc/1 WS stream error frame (rate_limited) after attach -> reaches handleStreamFrame
                    // (NOT ManagedProtocolException!) and suppresses 200ms cadence.
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                    conn.sendTextFrame(wireErrorJson(null, "rate_limited", null));
                } else if (testMode == 5) {
                    // Valid mc/1 WS attach error frame (rate_limited) -> reaches handleAttachFrame
                    // and escalates exponential backoff (>= 350ms by attempt 6).
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame(wireErrorJson(reqId, "rate_limited", null));
                } else {
                    // Post-attach stream ManagedProtocolException with consecutiveGracefulCloses==0 ->
                    // restores preAttachBackoffMs and escalates exponential backoff (>= 350ms by attempt 6).
                    conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
                    String reqId = extractRequestId(conn.readClientTextFrame());
                    conn.sendTextFrame(snapshotFrameJson(reqId, c2, plannedSnap));
                    conn.sendTextFrame("{\"kind\":\"bogus_kind\"}");
                }
                if (n >= 6) {
                    reached6M.countDown();
                }
            };
            try (MockLbServer lbA = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), mHandler);
                 MockLbServer lbB = testMode == 2
                         ? new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), mHandler)
                         : null) {
                String endpoints = testMode == 2
                        ? LB_HOST + ":" + lbA.port() + "," + LB_HOST + ":" + lbB.port()
                        : LB_HOST + ":" + lbA.port();
                CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                        "wss::discovery=" + endpoints + ";discovery_tls_roots=" + caPath + ";"
                );
                try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                        cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor c, DiscoverySnapshot s) {
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                            resnapshotReasons.add(reason);
                        }
                    });
                    try {
                        Assert.assertTrue("mode " + testMode + " expected 6 attempts", reached6M.await(10, TimeUnit.SECONDS));
                    } finally {
                        handle.close();
                    }
                    if (testMode == 3) {
                        Assert.assertTrue("mode 3 must observe not_authorized resnapshot reason, got " + resnapshotReasons,
                                resnapshotReasons.contains("not_authorized"));
                        Assert.assertFalse("mode 3 must not fail via protocol_error, got " + resnapshotReasons,
                                resnapshotReasons.contains("protocol_error"));
                    } else if (testMode == 4 || testMode == 5) {
                        Assert.assertTrue("mode " + testMode + " must observe rate_limited resnapshot reason, got " + resnapshotReasons,
                                resnapshotReasons.contains("rate_limited"));
                        Assert.assertFalse("mode " + testMode + " must not fail via protocol_error, got " + resnapshotReasons,
                                resnapshotReasons.contains("protocol_error"));
                    } else if (testMode == 6) {
                        Assert.assertTrue("mode 6 must observe protocol_error resnapshot reason, got " + resnapshotReasons,
                                resnapshotReasons.contains("protocol_error"));
                    }
                    long gap5To6Ms = TimeUnit.NANOSECONDS.toMillis(mConnNanos.get(5).longValue() - mConnNanos.get(4).longValue());
                    Assert.assertTrue(
                            "mode " + testMode + " during planned_upgrade must escalate backoff (>= 350ms), got " + gap5To6Ms + "ms",
                            gap5To6Ms >= 350L
                    );
                }
            }
        }
    }

    private void assertSingleLbTransientRecovers(
            Path caPath,
            SSLContext serverCtx,
            ManagedCursor cur,
            DiscoverySnapshot snapshot,
            long minElapsedMs,
            LbHandler firstAttemptAction
    ) throws Exception {
        final AtomicInteger attempts = new AtomicInteger();
        final long[] attemptNanos = new long[2];
        final Set<Integer> clientPorts = Collections.newSetFromMap(new ConcurrentHashMap<Integer, Boolean>());

        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), conn -> {
            int attempt = attempts.incrementAndGet();
            if (attempt <= 2) {
                attemptNanos[attempt - 1] = System.nanoTime();
            }
            clientPorts.add(Integer.valueOf(conn.socket.getPort()));
            if (attempt == 1) {
                firstAttemptAction.handle(conn);
                return;
            }
            Map<String, String> headers = conn.readUpgradeRequest();
            conn.send101(headers.get("sec-websocket-key"), AUTH_ID);
            String reqId = extractRequestId(conn.readClientTextFrame());
            conn.sendTextFrame(lookupOkJson(reqId, cur, snapshot));
        })) {
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(
                    "wss::discovery=" + LB_HOST + ":" + lb.port() + ";discovery_tls_roots=" + caPath + ";"
            );
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertTrue("expected recovery on attempt 2, got " + res, res.isActive());
                Assert.assertEquals(2, attempts.get());
                Assert.assertEquals("retry must use a fresh TCP socket", 2, clientPorts.size());
                if (minElapsedMs > 0L) {
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(attemptNanos[1] - attemptNanos[0]);
                    Assert.assertTrue("expected elapsed >= " + minElapsedMs + "ms, got " + elapsedMs + "ms",
                            elapsedMs >= minElapsedMs);
                }
            }
        }
    }

    private ManagedDiscoveryClient.LookupResult runSingleAttemptCheck(
            Path caPath,
            SSLContext serverCtx,
            LbHandler handler
    ) throws Exception {
        return runSingleAttemptCheck(caPath, serverCtx, null, handler);
    }

    private ManagedDiscoveryClient.LookupResult runSingleAttemptCheck(
            Path caPath,
            SSLContext serverCtx,
            String pinnedAuthority,
            LbHandler handler
    ) throws Exception {
        try (MockLbServer lb = new MockLbServer(serverCtx, false, InetAddress.getByName("127.0.0.1"), handler)) {
            String connectStr = "wss::discovery=" + LB_HOST + ":" + lb.port()
                    + ";discovery_tls_roots=" + caPath
                    + (pinnedAuthority != null ? ";discovery_authority=" + pinnedAuthority + ";" : ";");
            CoordinatorDiscoveryConfig cfg = CoordinatorDiscoveryConfig.fromConnectString(connectStr);
            try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(cfg, System::nanoTime, fixedResolver(LB_HOST, "127.0.0.1"))) {
                ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                Assert.assertEquals("fail-closed error must NOT retry on single LB", 1, lb.acceptedCount());
                return res;
            }
        }
    }

    private static void assertActiveLookupTrackingEmpty(CoordinatorDiscoveryClient client) throws Exception {
        Field activeSocketsField = CoordinatorDiscoveryClient.class.getDeclaredField("activeLookupSockets");
        activeSocketsField.setAccessible(true);
        Field activeByThreadField = CoordinatorDiscoveryClient.class.getDeclaredField("activeLookupSocketsByThread");
        activeByThreadField.setAccessible(true);
        Field activeAbortsField = CoordinatorDiscoveryClient.class.getDeclaredField("activeLookupAbortsByThread");
        activeAbortsField.setAccessible(true);
        Assert.assertEquals("activeLookupSockets must not retain sockets",
                0, ((Set<?>) activeSocketsField.get(client)).size());
        Assert.assertEquals("activeLookupSocketsByThread must not retain threads",
                0, ((Map<?, ?>) activeByThreadField.get(client)).size());
        Assert.assertEquals("activeLookupAbortsByThread must not retain abort handles",
                0, ((Map<?, ?>) activeAbortsField.get(client)).size());
    }

    private static void assertPerIpDialBudgetAndTcpNoDelay(
            CoordinatorDiscoveryConfig cfg,
            final InetAddress[] resolvedIps,
            long lookupTimeoutMs,
            final long[] stepAdvanceNanos,
            final boolean[] stepTimeout,
            List<Integer> expectedTimeouts,
            String expectedReason,
            Class<? extends Throwable> expectedTimeoutSuppressedCause
    ) throws Exception {
        Assert.assertEquals("expected single-endpoint config", 1, cfg.endpoints().size());
        Assert.assertEquals("stepAdvanceNanos length must match resolvedIps", resolvedIps.length, stepAdvanceNanos.length);
        Assert.assertEquals("stepTimeout length must match resolvedIps", resolvedIps.length, stepTimeout.length);
        Assert.assertTrue("expectedTimeouts size cannot exceed resolvedIps", expectedTimeouts.size() <= resolvedIps.length);

        final int port = cfg.endpoints().get(0).port();
        final AtomicLong manualClockNanos = new AtomicLong(1_000_000_000L);
        final AtomicReference<SocketTimeoutException> firstDialTimeoutRef = new AtomicReference<SocketTimeoutException>();
        final DialRecorder recorder = new DialRecorder();

        CoordinatorDiscoveryClient.HostResolver resolver = host -> {
            Assert.assertEquals(LB_HOST, host);
            return resolvedIps;
        };
        CoordinatorDiscoveryClient.SocketConnector connector = (socket, endpoint, timeoutMs) -> {
            int idx = recorder.record(socket, endpoint, timeoutMs);
            Assert.assertTrue("unexpected extra dial step " + idx, idx < resolvedIps.length);
            recorder.recordFailed(socket);
            if (stepAdvanceNanos[idx] != 0L) {
                manualClockNanos.addAndGet(stepAdvanceNanos[idx]);
            }
            if (stepTimeout[idx]) {
                SocketTimeoutException err = new SocketTimeoutException("connect timed out");
                firstDialTimeoutRef.compareAndSet(null, err);
                throw err;
            }
            throw new ConnectException("Connection refused");
        };

        try (CoordinatorDiscoveryClient client = new CoordinatorDiscoveryClient(
                cfg, manualClockNanos::get, resolver, connector)) {
            ManagedDiscoveryClient.LookupResult res = client.lookupFresh(lookupTimeoutMs);
            Assert.assertTrue("expected unavailable result, got " + res, res.isUnavailable());
            Assert.assertEquals(expectedReason, res.reason());
            if ("request_timeout".equals(expectedReason)) {
                Assert.assertTrue("expected SocketTimeoutException cause, got " + res.failureCause(),
                        res.failureCause() instanceof SocketTimeoutException);
                if (firstDialTimeoutRef.get() != null) {
                    Assert.assertSame("must preserve original dial SocketTimeoutException",
                            firstDialTimeoutRef.get(), res.failureCause());
                } else {
                    Assert.assertEquals("discovery connect timed out before dial", res.failureCause().getMessage());
                }
                Throwable[] suppressed = res.failureCause().getSuppressed();
                if (expectedTimeoutSuppressedCause == null) {
                    Assert.assertEquals("expected no suppressed error on timeout cause", 0, suppressed.length);
                } else {
                    Assert.assertEquals("expected 1 suppressed error on timeout cause", 1, suppressed.length);
                    Assert.assertTrue(
                            "expected suppressed " + expectedTimeoutSuppressedCause.getSimpleName() + ", got " + suppressed[0],
                            expectedTimeoutSuppressedCause.isInstance(suppressed[0])
                    );
                }
            } else {
                Assert.assertNotNull(res.failureCause());
                Assert.assertTrue("expected ConnectException root cause, got " + res.failureCause().getCause(),
                        res.failureCause().getCause() instanceof ConnectException);
            }

            List<InetSocketAddress> expectedEndpoints = new ArrayList<InetSocketAddress>(expectedTimeouts.size());
            for (int i = 0; i < expectedTimeouts.size(); i++) {
                expectedEndpoints.add(new InetSocketAddress(resolvedIps[i], port));
            }
            recorder.assertRecorded(expectedEndpoints, expectedTimeouts, expectedTimeouts.size(), expectedReason);
            assertActiveLookupTrackingEmpty(client);
        }
    }

    private static ManagedCursor cursor(String authId, long index) {
        return new ManagedCursor(authId, DB_ID, 1L, 1L, index);
    }

    private static long executePooledSingleLong(Query q, String sql) throws InterruptedException {
        final AtomicLong result = new AtomicLong(-1L);
        final AtomicReference<String> error = new AtomicReference<String>();
        q.sql(sql).handler(new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                if (batch.getRowCount() > 0) {
                    result.set(batch.getLongValue(0, 0));
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                error.set(message);
            }
        }).submit().await();
        if (error.get() != null) {
            Assert.fail("pooled query failed: " + error.get());
        }
        return result.get();
    }

    private static String extractRequestId(String reqJson) {
        Map<String, Object> obj = StrictMc1Json.parseObject(reqJson.getBytes(StandardCharsets.UTF_8), 16_384);
        return (String) obj.get("request_id");
    }

    private static CoordinatorDiscoveryClient.HostResolver fixedResolver(final String expectedHost, final String ip) {
        return host -> {
            Assert.assertEquals(expectedHost, host);
            return new InetAddress[]{InetAddress.getByName(ip)};
        };
    }

    private static String eventFrameJson(String streamId, ManagedCursor prev, ManagedCursor cur, DiscoverySnapshot snap) {
        Map<String, Object> obj = new LinkedHashMap<String, Object>();
        obj.put("cursor", cur.toJsonMap());
        obj.put("kind", "event");
        obj.put("payload", snap.toJsonMap());
        obj.put("previous_cursor", prev.toJsonMap());
        obj.put("stream_id", streamId);
        return StrictMc1Json.encodeCanonical(obj);
    }

    private static String lookupOkJson(String reqId, ManagedCursor cur, DiscoverySnapshot snap) {
        Map<String, Object> obj = new LinkedHashMap<String, Object>();
        obj.put("cursor", cur.toJsonMap());
        obj.put("format", "mc/1");
        obj.put("outcome", "ok");
        obj.put("projection", snap.toJsonMap());
        obj.put("reason", "none");
        obj.put("request_id", reqId);
        return StrictMc1Json.encodeCanonical(obj);
    }

    private static String lookupUnavailableJson(String reqId, String reason) {
        Map<String, Object> obj = new LinkedHashMap<String, Object>();
        obj.put("cursor", null);
        obj.put("format", "mc/1");
        obj.put("outcome", "unavailable");
        obj.put("projection", null);
        obj.put("reason", reason);
        obj.put("request_id", reqId);
        return StrictMc1Json.encodeCanonical(obj);
    }

    private static ManagedBinding makeBinding(String nodeId, long gen, long rev, int port, String tlsId) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", STORAGE_NS),
                DB_ID,
                new ManagedIntentRef("op-" + gen, DIGEST),
                gen,
                new ManagedGrantRef("op-" + gen, gen, new ManagedIncarnation(nodeId, gen)),
                rev,
                "wss://127.0.0.1:" + port,
                tlsId
        );
    }

    private static DiscoveryServer primary(String nodeId, long gen, long rev, int port, String tlsId, String zone, boolean ready) {
        return new DiscoveryServer(nodeId, gen, rev, DiscoveryServerRole.PRIMARY, "wss://127.0.0.1:" + port, tlsId, zone, ready);
    }

    private static DiscoveryServer replica(String nodeId, long gen, long rev, int port, String tlsId, String zone, boolean ready) {
        return new DiscoveryServer(nodeId, gen, rev, DiscoveryServerRole.REPLICA, "wss://127.0.0.1:" + port, tlsId, zone, ready);
    }

    private static String snapshotFrameJson(String reqId, ManagedCursor cur, DiscoverySnapshot snap) {
        Map<String, Object> obj = new LinkedHashMap<String, Object>();
        obj.put("cursor", cur.toJsonMap());
        obj.put("format", "mc/1");
        obj.put("kind", "snapshot");
        obj.put("projection", snap.toJsonMap());
        obj.put("request_id", reqId);
        return StrictMc1Json.encodeCanonical(obj);
    }

    private static String wireErrorJson(String reqId, String code, Long retryAfterMs) {
        Map<String, Object> err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("operation_id", null);
        err.put("retry_after_ms", retryAfterMs);
        Map<String, Object> env = new LinkedHashMap<String, Object>();
        env.put("error", err);
        env.put("format", "mc/1");
        env.put("request_id", reqId);
        return StrictMc1Json.encodeCanonical(env);
    }

    private static final class DialRecorder {
        private final List<Boolean> connectedBeforeConnect = new CopyOnWriteArrayList<Boolean>();
        private final List<InetSocketAddress> endpoints = new CopyOnWriteArrayList<InetSocketAddress>();
        private final List<Socket> failedSockets = new CopyOnWriteArrayList<Socket>();
        private final List<Boolean> tcpNoDelay = new CopyOnWriteArrayList<Boolean>();
        private final List<Integer> timeouts = new CopyOnWriteArrayList<Integer>();

        private void assertRecorded(
                List<InetSocketAddress> expectedEndpoints,
                List<Integer> expectedTimeouts,
                int expectedFailedClosed,
                String label
        ) {
            Assert.assertEquals(label + ": expectedEndpoints and expectedTimeouts size mismatch",
                    expectedEndpoints.size(), expectedTimeouts.size());
            Assert.assertEquals(label + ": dialed endpoints", expectedEndpoints, endpoints);
            Assert.assertEquals(label + ": dialed timeouts", expectedTimeouts, timeouts);
            List<Boolean> expectedAllTrue = Collections.nCopies(expectedEndpoints.size(), Boolean.TRUE);
            List<Boolean> expectedAllFalse = Collections.nCopies(expectedEndpoints.size(), Boolean.FALSE);
            Assert.assertEquals(label + ": TCP_NODELAY must be true before connect", expectedAllTrue, tcpNoDelay);
            Assert.assertEquals(label + ": socket must not be connected before connect", expectedAllFalse, connectedBeforeConnect);
            Assert.assertEquals(label + ": failed candidate socket count", expectedFailedClosed, failedSockets.size());
            for (int i = 0; i < failedSockets.size(); i++) {
                Assert.assertTrue(label + ": failed candidate socket must be closed", failedSockets.get(i).isClosed());
            }
        }

        private void clear() {
            endpoints.clear();
            timeouts.clear();
            tcpNoDelay.clear();
            connectedBeforeConnect.clear();
            failedSockets.clear();
        }

        private int record(Socket socket, InetSocketAddress endpoint, int timeoutMs) throws IOException {
            int idx = endpoints.size();
            endpoints.add(endpoint);
            timeouts.add(Integer.valueOf(timeoutMs));
            tcpNoDelay.add(Boolean.valueOf(socket.getTcpNoDelay()));
            connectedBeforeConnect.add(Boolean.valueOf(socket.isConnected()));
            return idx;
        }

        private void recordFailed(Socket socket) {
            failedSockets.add(socket);
        }
    }

    private interface LbHandler {
        void handle(LbConn conn) throws IOException;
    }

    private static final class LbConn {
        private final InputStream in;
        private final OutputStream out;
        private volatile String requestTarget;
        private final SSLSocket socket;

        private LbConn(SSLSocket socket) throws IOException {
            this.socket = socket;
            this.in = new BufferedInputStream(socket.getInputStream(), 8192);
            this.out = socket.getOutputStream();
        }

        private String readClientTextFrame() throws IOException {
            int b0 = readByte();
            int b1 = readByte();
            int opcode = b0 & 0x0F;
            boolean masked = (b1 & 0x80) != 0;
            int len = b1 & 0x7F;
            if (len == 126) {
                len = (readByte() << 8) | readByte();
            } else if (len == 127) {
                long l = 0L;
                for (int i = 0; i < 8; i++) {
                    l = (l << 8) | readByte();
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
                    payload[i] = (byte) (payload[i] ^ mask[i & 3]);
                }
            }
            if (opcode != 0x1) {
                throw new IOException("expected TEXT frame, got opcode " + opcode);
            }
            return new String(payload, StandardCharsets.UTF_8);
        }

        private Map<String, String> readUpgradeRequest() throws IOException {
            ByteArrayOutputStream buf = new ByteArrayOutputStream(512);
            int state = 0;
            while (state < 4) {
                int b = in.read();
                if (b < 0) {
                    throw new EOFException("EOF reading client HTTP upgrade");
                }
                buf.write(b);
                if ((state == 0 && b == '\r')
                        || (state == 1 && b == '\n')
                        || (state == 2 && b == '\r')
                        || (state == 3 && b == '\n')) {
                    state++;
                } else {
                    state = (b == '\r') ? 1 : 0;
                }
            }
            String raw = new String(buf.toByteArray(), StandardCharsets.US_ASCII);
            String[] lines = raw.split("\r\n");
            if (lines.length > 0) {
                String[] reqLine = lines[0].split(" ");
                if (reqLine.length >= 2) {
                    this.requestTarget = reqLine[1];
                }
            }
            Map<String, String> headers = new LinkedHashMap<String, String>();
            for (int i = 1; i < lines.length; i++) {
                int colon = lines[i].indexOf(':');
                if (colon > 0) {
                    headers.put(lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT),
                            lines[i].substring(colon + 1).trim());
                }
            }
            return headers;
        }

        private String requestTarget() {
            return requestTarget;
        }

        private void send101(String secKey, String authorityHeader) throws IOException {
            String accept = wsAccept(secKey);
            StringBuilder resp = new StringBuilder();
            resp.append("HTTP/1.1 101 Switching Protocols\r\n")
                    .append("Upgrade: websocket\r\n")
                    .append("Connection: Upgrade\r\n")
                    .append("Sec-WebSocket-Accept: ").append(accept).append("\r\n");
            if (authorityHeader != null) {
                resp.append("X-QuestDB-Authority: ").append(authorityHeader).append("\r\n");
            }
            resp.append("\r\n");
            sendRawHttp(resp.toString());
        }

        private void sendCloseFrame(int code) throws IOException {
            byte[] payload = new byte[]{(byte) ((code >> 8) & 0xFF), (byte) (code & 0xFF)};
            sendFrame(0x8, payload);
        }

        private void sendFrame(int opcode, byte[] payload) throws IOException {
            int len = payload.length;
            ByteArrayOutputStream frame = new ByteArrayOutputStream(len + 10);
            frame.write(0x80 | (opcode & 0x0F));
            if (len <= 125) {
                frame.write(len);
            } else if (len <= 65_535) {
                frame.write(126);
                frame.write((len >> 8) & 0xFF);
                frame.write(len & 0xFF);
            } else {
                frame.write(127);
                for (int shift = 56; shift >= 0; shift -= 8) {
                    frame.write((int) ((((long) len) >> shift) & 0xFF));
                }
            }
            frame.write(payload);
            out.write(frame.toByteArray());
            out.flush();
        }

        private void sendHttpJsonError(int status, String reason, String code, Long retryAfterMs) throws IOException {
            String body = wireErrorJson(null, code, retryAfterMs);
            byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
            StringBuilder resp = new StringBuilder();
            resp.append("HTTP/1.1 ").append(status).append(' ').append(reason).append("\r\n")
                    .append("Content-Type: application/json\r\n")
                    .append("Content-Length: ").append(bodyBytes.length).append("\r\n\r\n");
            out.write(resp.toString().getBytes(StandardCharsets.US_ASCII));
            out.write(bodyBytes);
            out.flush();
        }

        private void sendRawHttp(String raw) throws IOException {
            out.write(raw.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        private void sendTextFrame(String text) throws IOException {
            sendFrame(0x1, text.getBytes(StandardCharsets.UTF_8));
        }

        private boolean tryReadClientCloseFrameWithCode(int timeoutMs, int expectedCode) {
            try {
                socket.setSoTimeout(timeoutMs);
                int b0 = in.read();
                int b1 = in.read();
                if (b0 < 0 || b1 < 0) {
                    return false;
                }
                boolean fin = (b0 & 0x80) != 0;
                int opcode = b0 & 0x0F;
                boolean masked = (b1 & 0x80) != 0;
                int len = b1 & 0x7F;
                if (!fin || opcode != 0x8 || !masked || len < 2 || len > 125) {
                    return false;
                }
                byte[] mask = new byte[4];
                readFully(mask);
                byte[] payload = new byte[len];
                readFully(payload);
                for (int i = 0; i < len; i++) {
                    payload[i] = (byte) (payload[i] ^ mask[i & 3]);
                }
                int code = ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF);
                return code == expectedCode;
            } catch (IOException ignored) {
                return false;
            }
        }

        private static String wsAccept(String secKey) {
            try {
                MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
                sha1.update((secKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
                return Base64.getEncoder().encodeToString(sha1.digest());
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }

        private int readByte() throws IOException {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("EOF reading client WS frame");
            }
            return b;
        }

        private void readFully(byte[] dst) throws IOException {
            int off = 0;
            while (off < dst.length) {
                int n = in.read(dst, off, dst.length - off);
                if (n < 0) {
                    throw new EOFException("EOF reading client WS frame payload");
                }
                off += n;
            }
        }
    }

    private static final class MockLbServer implements Closeable {
        private final AtomicInteger accepted = new AtomicInteger();
        private final Thread acceptThread;
        private final List<SSLSocket> activeSockets = new CopyOnWriteArrayList<SSLSocket>();
        private final LbHandler handler;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final SSLServerSocket serverSocket;
        private final List<Thread> workers = new CopyOnWriteArrayList<Thread>();

        private MockLbServer(SSLContext ctx, boolean needClientAuth, InetAddress bindAddr, LbHandler handler) throws IOException {
            this(ctx, needClientAuth, bindAddr, 0, handler);
        }

        private MockLbServer(SSLContext ctx, boolean needClientAuth, InetAddress bindAddr, int port, LbHandler handler) throws IOException {
            this.handler = handler;
            this.serverSocket = (SSLServerSocket) ctx.getServerSocketFactory().createServerSocket(port, 50, bindAddr);
            this.serverSocket.setEnabledProtocols(new String[]{"TLSv1.3"});
            this.serverSocket.setNeedClientAuth(needClientAuth);
            this.acceptThread = new Thread(this::acceptLoop, "mock-lb-accept");
            this.acceptThread.setDaemon(true);
            this.acceptThread.start();
        }

        @Override
        public void close() throws IOException {
            running.set(false);
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
            try {
                acceptThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            for (SSLSocket s : activeSockets) {
                try {
                    s.close();
                } catch (IOException ignored) {
                }
            }
            activeSockets.clear();
            for (Thread w : workers) {
                w.interrupt();
            }
            for (Thread w : workers) {
                try {
                    w.join(2_000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            workers.clear();
        }

        private void acceptLoop() {
            while (running.get()) {
                final SSLSocket sock;
                try {
                    sock = (SSLSocket) serverSocket.accept();
                } catch (IOException e) {
                    if (!running.get()) {
                        return;
                    }
                    continue;
                }
                activeSockets.add(sock);
                accepted.incrementAndGet();
                final Thread[] self = new Thread[1];
                Thread worker = new Thread(() -> {
                    try {
                        sock.setSoTimeout(10_000);
                        sock.startHandshake();
                        handler.handle(new LbConn(sock));
                    } catch (IOException ignored) {
                        // Expected on TLS rejection, abort, or disconnect tests.
                    } finally {
                        activeSockets.remove(sock);
                        try {
                            sock.close();
                        } catch (IOException ignored) {
                        }
                        if (self[0] != null) {
                            workers.remove(self[0]);
                        }
                    }
                }, "mock-lb-conn");
                self[0] = worker;
                worker.setDaemon(true);
                workers.add(worker);
                worker.start();
            }
        }

        private int acceptedCount() {
            return accepted.get();
        }

        private int port() {
            return serverSocket.getLocalPort();
        }
    }
}
