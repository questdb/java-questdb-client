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
import io.questdb.client.Query;
import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.qwp.client.QwpAuthFailedException;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpNoEligibleServerException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpRoleMismatchException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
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
import io.questdb.client.cutlass.qwp.client.managed.SharedDiscoveryHub;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exhaustive end-to-end TLS 1.3 integration tests for Wave T3-CLIENT:
 * <ul>
 *   <li>One-way TLS 1.3 ad-hoc discovery (no client cert) + QuestDB ACL enforcement + authority pinning</li>
 *   <li>Optional strict mTLS mode</li>
 *   <li>Zone-aware read routing ({@code REPLICA > PRIMARY} for {@code target=any}, {@code prefer} vs {@code strict},
 *       {@code target=replica} never hitting primary)</li>
 *   <li>Watch-driven lifecycle (healthy sockets stay open; removed/demoted servers reconnect cleanly after
 *       in-flight query completes)</li>
 *   <li>Defense-in-depth TLS SAN verification &amp; {@code SERVER_INFO} role-mismatch refresh</li>
 *   <li>Coordinator quorum loss asymmetry: reads retain last-known topology + mark {@link ConnectionHealth}
 *       discovery-degraded; writes remain strictly fail-closed ({@code D-36})</li>
 *   <li>Unified {@link QuestDB#connect(CharSequence)} sharing ONE {@link CoordinatorDiscoveryClient} and
 *       ONE coordinator watch slot across both {@code SenderPool} and {@code QueryClientPool}, surviving
 *       primary failover while replica reads continue uninterrupted</li>
 * </ul>
 */
public class QwpTopologyDiscoveryIntegrationTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String AUTH_ID_OTHER = "99999999-9999-4999-8999-999999999999";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_P1 = "10000000-0000-4000-8000-000000000001";
    private static final String NODE_P2 = "10000000-0000-4000-8000-000000000002";
    private static final String NODE_R1 = "20000000-0000-4000-8000-000000000001";
    private static final String NODE_R2 = "20000000-0000-4000-8000-000000000002";
    private static final String NODE_R3 = "20000000-0000-4000-8000-000000000003";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testOneWayTlsAdHocDiscoveryQuestDbAclAndAuthorityPinning() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("one-way-tls").toPath();
            CertAndKey discCa = ManagedTestPki.createCa("disc-ca");
            CertAndKey qdbCa = ManagedTestPki.createCa("qdb-ca");
            CertAndKey discSrv = ManagedTestPki.issueLeaf(discCa, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey qdbSrv = ManagedTestPki.issueLeaf(qdbCa, "qdb-r1", new String[]{"qdb-r1.internal"}, null, new String[]{"127.0.0.1"});
            Path discCaPath = discCa.writeCert(dir, "disc-ca.pem");
            Path qdbCaPath = qdbCa.writeCert(dir, "qdb-ca.pem");

            String expectedBasic = "Basic " + Base64.getEncoder()
                    .encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8));

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(discSrv, null, false, AUTH_ID);
                 TestC5DiscoveryServer rogueVoter = new TestC5DiscoveryServer(discSrv, null, false, AUTH_ID_OTHER);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         qdbSrv, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 101L, "t")) {
                r1.setExpectedAuthorizationHeader(expectedBasic);
                DiscoveryServer srvR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "qdb-r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(srvR1)));
                rogueVoter.setState(cursor(AUTH_ID_OTHER, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(srvR1)));

                // 1. Ad-hoc one-way TLS (NO client cert, NO discovery_authority, NO discovery_cluster!).
                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + discCaPath
                        + ";tls_roots=" + qdbCaPath
                        + ";username=alice;password=secret;zone=eu-west-1a;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(cfg)) {
                    client.connect();
                    // Verify coordinator NEVER received Authorization header or client cert identity.
                    Assert.assertNull(c5.lastObservedIdentity());
                    Assert.assertFalse(c5.lastUpgradeHeaders().containsKey("authorization"));
                    Assert.assertEquals(101L, executeSingleLong(client, "SELECT 1"));
                }

                // 2. Wrong QuestDB credentials rejected by QuestDB ACL (401), never sent to coordinator.
                String badCreds = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + discCaPath
                        + ";tls_roots=" + qdbCaPath
                        + ";username=alice;password=wrong;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(badCreds)) {
                    try {
                        client.connect();
                        Assert.fail("expected QwpAuthFailedException from QuestDB ACL");
                    } catch (QwpAuthFailedException expected) {
                        Assert.assertEquals(401, expected.getStatusCode());
                    }
                }

                // 3. In-memory authority pinning: after learning AUTH_ID from c5, rogueVoter with AUTH_ID_OTHER is rejected!
                // 3a. Standard voter rejecting mismatched X-QuestDB-Authority header with HTTP 409.
                String mixedVoters = "wss::discovery=127.0.0.1:" + c5.getPort() + ",127.0.0.1:" + rogueVoter.getPort()
                        + ";discovery_tls_roots=" + discCaPath + ";";
                try (CoordinatorDiscoveryClient disc = ManagedDiscoveryClient.fromConfig(mixedVoters)) {
                    Assert.assertNull(disc.pinnedAuthorityId());
                    ManagedDiscoveryClient.LookupResult ok = disc.lookupFresh(3_000L);
                    Assert.assertTrue(ok.isOk());
                    Assert.assertEquals(AUTH_ID, disc.pinnedAuthorityId());

                    // Take c5 down; second lookup falls over to rogueVoter which rejects X-QuestDB-Authority with 409.
                    c5.close();
                    ManagedDiscoveryClient.LookupResult second = disc.lookupFresh(3_000L);
                    Assert.assertTrue("expected refusal against mismatched authority voter, got " + second,
                            second.isRefused());
                    Assert.assertEquals("authority_mismatch", second.errorCode());
                }

                // 3b. Rogue voter ignoring X-QuestDB-Authority header and returning a reply body with drifted
                //     cursor.authority_id=AUTH_ID_OTHER: client-side validateAndPinCoherence() MUST reject it!
                try (TestC5DiscoveryServer goodVoter2 = new TestC5DiscoveryServer(discSrv, null, false, AUTH_ID)) {
                    goodVoter2.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(srvR1)));
                    rogueVoter.setSkipAuthorityValidation(true);
                    int rogueLookupsBefore = rogueVoter.lookupCount();
                    String bodyDriftVoters = "wss::discovery=127.0.0.1:" + goodVoter2.getPort() + ",127.0.0.1:" + rogueVoter.getPort()
                            + ";discovery_tls_roots=" + discCaPath + ";";
                    try (CoordinatorDiscoveryClient disc = ManagedDiscoveryClient.fromConfig(bodyDriftVoters)) {
                        ManagedDiscoveryClient.LookupResult ok = disc.lookupFresh(3_000L);
                        Assert.assertTrue(ok.isOk());
                        Assert.assertEquals(AUTH_ID, disc.pinnedAuthorityId());

                        goodVoter2.close();
                        ManagedDiscoveryClient.LookupResult drifted = disc.lookupFresh(3_000L);
                        Assert.assertTrue("expected client-side rejection on drifted body authority_id, got " + drifted,
                                drifted.isUnavailable());
                        Assert.assertTrue("rogueVoter must have sent the drifted body",
                                rogueVoter.lookupCount() > rogueLookupsBefore);
                        Assert.assertNotNull(drifted.failure());
                        Assert.assertTrue("expected pinned authority mismatch diagnostic, got: " + drifted.failure(),
                                drifted.failure().contains("does not match pinned authority"));
                    }
                }
            }
        });
    }

    @Test
    public void testZoneAwareReadRoutingReplicaOverPrimaryPreferVsStrict() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("zone-routing").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey pCert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer primaryNode = new TestManagedQwpQueryServer(
                         pCert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 10L, "t");
                 TestManagedQwpQueryServer replicaLocal = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 20L, "t");
                 TestManagedQwpQueryServer replicaRemote = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1b", 30L, "t")) {

                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, primaryNode.getPort(), "p1.internal");
                DiscoveryServer sP = primary(NODE_P1, 1L, 1L, primaryNode.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, replicaLocal.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer sR2 = replica(NODE_R2, 1L, 1L, replicaRemote.getPort(), "r2.internal", "eu-west-1b", true);

                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP, sR1, sR2)));

                // 1. target=any + zone=eu-west-1a -> picks same-zone REPLICA (20) over same-zone PRIMARY (10).
                String baseCfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(baseCfg + "target=any;zone=eu-west-1a;")) {
                    qc.connect();
                    Assert.assertEquals(20L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(0, primaryNode.readHandshakes());
                }

                // 2. Same-zone replica goes down: prefer falls back to same-zone PRIMARY (10) before cross-zone replica (30)!
                replicaLocal.setRejectConnections(true);
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(baseCfg + "target=any;zone=eu-west-1a;zone_policy=prefer;")) {
                    qc.connect();
                    Assert.assertEquals(10L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(0, replicaRemote.readHandshakes());
                }

                // 3. Same-zone primary also goes down: prefer falls back to cross-zone replica (30),
                //    while strict fails fast with QwpNoEligibleServerException / never connects cross-zone!
                primaryNode.setRejectConnections(true);
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(baseCfg + "target=any;zone=eu-west-1a;zone_policy=prefer;")) {
                    qc.connect();
                    Assert.assertEquals(30L, executeSingleLong(qc, "SELECT 1"));
                }

                // Only cross-zone server in topology + zone_policy=strict -> fails fast with QwpNoEligibleServerException!
                c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR2)));
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(baseCfg + "target=any;zone=eu-west-1a;zone_policy=strict;")) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpNoEligibleServerException under zone_policy=strict");
                    } catch (QwpNoEligibleServerException expected) {
                        Assert.assertEquals("strict", expected.getZonePolicy());
                        Assert.assertEquals("eu-west-1a", expected.getClientZone());
                    }
                }

                // 4. Primary-only cluster + target=replica -> fails with QwpRoleMismatchException (never hits primary!).
                primaryNode.setRejectConnections(false);
                int primaryReadsBefore = primaryNode.readHandshakes();
                c5.setState(cursor(AUTH_ID, 3L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Collections.singletonList(sP)));
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(baseCfg + "target=replica;")) {
                    try {
                        qc.connect();
                        Assert.fail("expected QwpRoleMismatchException when no replica exists");
                    } catch (QwpRoleMismatchException expected) {
                        Assert.assertEquals(primaryReadsBefore, primaryNode.readHandshakes());
                    }
                }
            }
        });
    }

    @Test
    public void testWatchLifecycleNoThunderingHerdAndReconnectOnRemovalOrRoleFlip() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("watch-lifecycle").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 21L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 22L, "t")) {

                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer sR2 = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath
                        + ";target=replica;zone=eu-west-1a;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    qc.connect();
                    Assert.assertEquals(21L, executeSingleLong(qc, "SELECT 1"));
                    int r1HandshakesBefore = r1.readHandshakes();

                    // Adding r2 via watch must NOT disconnect the healthy matching connection to r1!
                    awaitWatches(c5, 1);
                    c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive("none", Arrays.asList(sR1, sR2)));
                    Thread.sleep(150);
                    Assert.assertFalse(qc.isReconnectNeededForTest());
                    Assert.assertEquals(21L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals("must not reconnect healthy matching socket", r1HandshakesBefore, r1.readHandshakes());

                    // Pause an in-flight query on r1 while watch removes r1 -> in-flight query finishes cleanly,
                    // and the NEXT query transparently reconnects to r2!
                    CountDownLatch inQuery = new CountDownLatch(1);
                    CountDownLatch releaseQuery = new CountDownLatch(1);
                    r1.setBeforeQueryReplyHook(() -> {
                        inQuery.countDown();
                        try {
                            releaseQuery.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                        }
                    });
                    AtomicLong inFlightResult = new AtomicLong();
                    Thread queryThread = new Thread(() -> inFlightResult.set(executeSingleLong(qc, "SELECT 1")));
                    queryThread.start();
                    Assert.assertTrue(inQuery.await(5, TimeUnit.SECONDS));

                    // Remove r1 via watch while query is in flight.
                    c5.setState(cursor(AUTH_ID, 3L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR2)));
                    awaitTrue(() -> qc.isReconnectNeededForTest(), 5_000L);
                    releaseQuery.countDown();
                    queryThread.join(5_000L);
                    Assert.assertEquals("in-flight query on r1 must complete cleanly", 21L, inFlightResult.get());

                    // Next query reconnects seamlessly to r2!
                    Assert.assertEquals(22L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(NODE_R2, qc.getConnectedDiscoveryServer().nodeId());
                }
            }
        });
    }

    @Test
    public void testDefenseInDepthSanVerificationAndServerInfoRoleMismatchRefresh() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("defense-in-depth").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            // wrongSanServer presents cert for "impostor.internal", NOT "expected-r1.internal".
            CertAndKey wrongSanCert = ManagedTestPki.issueLeaf(ca, "impostor", new String[]{"impostor.internal"}, null, null);
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer wrongSanNode = new TestManagedQwpQueryServer(
                         wrongSanCert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 50L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 51L, "t")) {

                // 1. Wrong SAN fails TLS verification before any query bytes are sent!
                DiscoveryServer badSanEntry = replica(NODE_R1, 1L, 1L, wrongSanNode.getPort(), "expected-r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(badSanEntry)));
                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";target=replica;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    try {
                        qc.connect();
                        Assert.fail("expected TLS SAN verification failure");
                    } catch (HttpClientException expected) {
                        Assert.assertEquals(0, wrongSanNode.queryCount());
                    }
                }

                // 2. SERVER_INFO role mismatch (node promoted to PRIMARY while initial snapshot ONLY listed it as REPLICA)
                //    MUST trigger one-shot lookupFresh() refresh to discover newly published replica r2!
                CertAndKey staleRoleCert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
                try (TestManagedQwpQueryServer promotedNode = new TestManagedQwpQueryServer(
                        staleRoleCert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 60L, "t")) {
                    DiscoveryServer staleEntry = replica(NODE_R1, 1L, 1L, promotedNode.getPort(), "r1.internal", "eu-west-1a", true);
                    DiscoveryServer realReplica = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                    // Lookup #1 returns ONLY staleEntry (no r2 yet); lookup #2 (triggered by SERVER_INFO mismatch) returns realReplica.
                    c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive("none", Collections.singletonList(staleEntry)));
                    int lookupsBefore = c5.lookupCount();
                    final AtomicInteger refreshStep = new AtomicInteger(0);
                    c5.setOnLookupHook(() -> {
                        if (refreshStep.incrementAndGet() >= 2) {
                            c5.setState(cursor(AUTH_ID, 3L), DiscoverySnapshot.noActive("none", Collections.singletonList(realReplica)));
                        }
                    });
                    try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                        qc.connect();
                        Assert.assertEquals(51L, executeSingleLong(qc, "SELECT 1"));
                        Assert.assertEquals(0, promotedNode.queryCount());
                        Assert.assertTrue("promotedNode must have been dialed and rejected on SERVER_INFO",
                                promotedNode.readHandshakes() >= 1);
                        Assert.assertTrue("SERVER_INFO role mismatch must trigger second lookupFresh()",
                                c5.lookupCount() - lookupsBefore >= 2);
                        Assert.assertEquals(NODE_R2, qc.getConnectedDiscoveryServer().nodeId());
                    } finally {
                        c5.setOnLookupHook(null);
                    }
                }
            }
        });
    }

    @Test
    public void testQuorumLossReadFallbackDegradedHealthVsWriteFailClosed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("quorum-loss").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey pCert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer primaryNode = new TestManagedQwpQueryServer(
                         pCert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 70L, "t");
                 TestManagedQwpQueryServer replicaNode = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 71L, "t")) {

                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, primaryNode.getPort(), "p1.internal");
                primaryNode.setExpectedBinding(b1.base64UrlBinding());
                DiscoveryServer sP = primary(NODE_P1, 1L, 1L, primaryNode.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, replicaNode.getPort(), "r1.internal", "eu-west-1a", true);

                // Initial startup during quorum loss fails closed for BOTH reads and writes.
                c5.setQuorumUnavailable(true);
                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg)) {
                    try {
                        qc.connect();
                        Assert.fail("initial read connect during quorum loss must fail");
                    } catch (QwpManagedDiscoveryUnavailableException expected) {
                        Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, expected.getReason());
                    }
                }

                // Restore quorum and connect read client.
                c5.setQuorumUnavailable(false);
                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(PrimaryProjection.active(b1), Arrays.asList(sP, sR1)));
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(cfg + "target=replica;")) {
                    qc.connect();
                    Assert.assertFalse(qc.health().isDiscoveryDegraded());
                    Assert.assertEquals(71L, executeSingleLong(qc, "SELECT 1"));

                    // Lose coordinator quorum AND drop the replica socket to force a read reconnect during quorum loss!
                    c5.setQuorumUnavailable(true);
                    replicaNode.disconnectAll();
                    // Read client falls back to last-known topology, reconnects to replicaNode, succeeds, and marks health degraded!
                    Assert.assertEquals(71L, executeSingleLong(qc, "SELECT 1"));
                    ConnectionHealth h = qc.health();
                    Assert.assertEquals(ConnectionHealth.State.CONNECTED, h.getState());
                    Assert.assertTrue("read client health must be discovery-degraded during quorum loss", h.isDiscoveryDegraded());

                    // Meanwhile a NEW write Sender MUST still fail closed (D-36: zero cached fallback for writes!).
                    try {
                        Sender.fromConfig(cfg).close();
                        Assert.fail("write Sender must fail closed during quorum loss");
                    } catch (RuntimeException expected) {
                        // D-36 preserved
                    }

                    // Restore quorum -> watch reconnects & delivers fresh snapshot -> degraded clears!
                    c5.setQuorumUnavailable(false);
                    c5.setState(cursor(AUTH_ID, 2L), new DiscoverySnapshot(PrimaryProjection.active(b1), Arrays.asList(sP, sR1)));
                    awaitTrue(() -> !qc.health().isDiscoveryDegraded(), 5_000L);
                }
            }
        });
    }

    @Test
    public void testUnifiedQuestDbSharedWatchSlotLoadSpreadAndPrimaryFailover() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("questdb-unified").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey p2Cert = ManagedTestPki.issueLeaf(ca, "p2", new String[]{"p2.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                         p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer p2 = new TestManagedQwpQueryServer(
                         p2Cert, "prod", NODE_P2, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1b", 200L, "metrics");
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 301L, "metrics");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 302L, "metrics")) {

                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal");
                p1.setExpectedBinding(b1.base64UrlBinding());
                DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                DiscoveryServer sR2 = replica(NODE_R2, 1L, 1L, r2.getPort(), "r2.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1, sR2)));

                // Limit coordinator to ONLY 1 watch slot! With sender_pool_max=3 + query_pool_max=4,
                // QuestDBImpl MUST share 1 single watch slot across all pooled senders & query workers!
                c5.setLimitsPerIdentity(32, 1);

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=any;"
                        + "sender_pool_min=2;sender_pool_max=3;"
                        + "query_pool_min=4;query_pool_max=4;";

                try (QuestDB db = QuestDB.connect(cfg)) {
                    awaitWatches(c5, 1);
                    Assert.assertEquals("QuestDB must consume exactly 1 coordinator watch slot", 1, c5.activeWatchCount());
                    Assert.assertEquals("no watch slot refusals expected", 0, c5.refusedWatchCount());

                    // Writes go strictly to primary p1 with durable ACK.
                    try (Sender sender = db.borrowSender()) {
                        sender.table("metrics").longColumn("v", 1L).at(1_000_000L, ChronoUnit.MICROS);
                        Assert.assertTrue(sender.drain(5_000L));
                    }
                    Assert.assertTrue(p1.writeFramesReceived() >= 1);
                    Assert.assertEquals(0, r1.writeFramesReceived());
                    Assert.assertEquals(0, r2.writeFramesReceived());

                    // Reads go strictly to same-zone replicas (never primary) and spread across pooled workers!
                    Set<Long> observedReplicaMarkers = new HashSet<>();
                    Query[] leases = new Query[4];
                    try {
                        for (int i = 0; i < leases.length; i++) {
                            leases[i] = db.borrowQuery();
                        }
                        for (int i = 0; i < leases.length; i++) {
                            long val = executePooledSingleLong(leases[i], "SELECT 1");
                            Assert.assertTrue("read hit primary instead of same-zone replica: " + val,
                                    val == 301L || val == 302L);
                            observedReplicaMarkers.add(Long.valueOf(val));
                        }
                    } finally {
                        for (Query q : leases) {
                            if (q != null) {
                                q.close();
                            }
                        }
                    }
                    Assert.assertEquals(0, p1.readHandshakes());

                    // Primary failover (P1 -> NoActive -> P2): reads on replicas continue uninterrupted!
                    c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive("failover", Arrays.asList(sR1, sR2)));
                    try (Query q = db.borrowQuery()) {
                        long duringFailover = executePooledSingleLong(q, "SELECT 1");
                        Assert.assertTrue(duringFailover == 301L || duringFailover == 302L);
                    }

                    ManagedBinding b2 = makeBinding(NODE_P2, 2L, 1L, p2.getPort(), "p2.internal");
                    p2.setExpectedBinding(b2.base64UrlBinding());
                    DiscoveryServer sP2 = primary(NODE_P2, 2L, 1L, p2.getPort(), "p2.internal", "eu-west-1b", true);
                    c5.setState(cursor(AUTH_ID, 3L), new DiscoverySnapshot(
                            PrimaryProjection.active(b2), Arrays.asList(sP2, sR1, sR2)));
                    p1.disconnectAll();

                    // Writes fail over cleanly to P2!
                    try (Sender sender = db.borrowSender()) {
                        sender.table("metrics").longColumn("v", 2L).at(2_000_000L, ChronoUnit.MICROS);
                        Assert.assertTrue(sender.drain(5_000L));
                    }
                    Assert.assertTrue(p2.writeFramesReceived() >= 1);
                }
                // After QuestDB.close(), shared watch is closed cleanly (0 active watches).
                awaitWatches(c5, 0);
            }
        });
    }

    @Test
    public void testMtlsDiscoveryModeAndDirectAddrStrictZonePolicy() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("mtls-and-direct-strict").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r2Cert = ManagedTestPki.issueLeaf(ca, "r2", new String[]{"r2.internal"}, null, new String[]{"127.0.0.1"});
            String clientSan = "spiffe://prod.cluster/ns/qwp/sa/query-mtls";
            CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "query-client", null, new String[]{clientSan}, null);
            Path caPath = ca.writeCert(dir, "ca.pem");
            Path certPath = clientCert.writeCert(dir, "client.pem");
            Path keyPath = clientCert.writeKey(dir, "client.key");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, true, AUTH_ID, clientSan);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 81L, "t");
                 TestManagedQwpQueryServer r2 = new TestManagedQwpQueryServer(
                         r2Cert, "prod", NODE_R2, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1b", 82L, "t")) {

                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR1)));

                // 1. mTLS discovery mode succeeds with valid client cert + auto-extracted SPIFFE SAN.
                String mtlsCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";discovery_tls_cert=" + certPath
                        + ";discovery_tls_key=" + keyPath
                        + ";target=replica;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(mtlsCfg)) {
                    qc.connect();
                    Assert.assertEquals(81L, executeSingleLong(qc, "SELECT 1"));
                    Assert.assertEquals(clientSan, c5.lastObservedIdentity());
                }

                // 2. One-way TLS client against mTLS-requiring coordinator fails closed.
                String oneWayCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath + ";target=replica;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(oneWayCfg)) {
                    try {
                        qc.connect();
                        Assert.fail("one-way TLS must fail against discovery.auth=mtls coordinator");
                    } catch (QwpManagedDiscoveryUnavailableException expected) {
                        Assert.assertNotNull(expected.getMessage());
                    }
                }

                // 3. Static direct addr= mode with zone_policy=strict rejects mismatched zone and accepts matching zone.
                String directWrongZone = "wss::addr=127.0.0.1:" + r2.getPort()
                        + ";tls_roots=" + caPath + ";zone=eu-west-1a;zone_policy=strict;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(directWrongZone)) {
                    try {
                        qc.connect();
                        Assert.fail("direct addr= with zone_policy=strict must reject server in eu-west-1b");
                    } catch (QwpNoEligibleServerException expected) {
                        Assert.assertEquals("strict", expected.getZonePolicy());
                    }
                }
                String directMatchZone = "wss::addr=127.0.0.1:" + r2.getPort() + ",127.0.0.1:" + r1.getPort()
                        + ";tls_roots=" + caPath + ";zone=eu-west-1a;zone_policy=strict;";
                try (QwpQueryClient qc = QwpQueryClient.fromConfig(directMatchZone)) {
                    qc.connect();
                    Assert.assertEquals(81L, executeSingleLong(qc, "SELECT 1"));
                }
            }
        });
    }

    @Test
    public void testSharedDiscoveryHubFanoutIsolationNonOwningViewAndAggregateDegradedHealth() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("shared-hub").toPath();
            CertAndKey ca = ManagedTestPki.createCa("shared-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 91L, "t")) {

                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR1)));

                String discStr = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                DiscoveryConnectConfig discCfg = DiscoveryConnectConfig.parse(discStr);

                try (SharedDiscoveryHub hub = new SharedDiscoveryHub(discCfg)) {
                    ManagedDiscoveryClient view = hub.sharedClient();
                    // Closing the non-owning view must NOT close the underlying hub!
                    view.close();

                    CountDownLatch listener2SawInitial = new CountDownLatch(1);
                    CountDownLatch listener2SawUpdate = new CountDownLatch(1);
                    AtomicInteger listener1Calls = new AtomicInteger();
                    ManagedDiscoveryClient.WatchHandle h1 = view.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            listener1Calls.incrementAndGet();
                            throw new RuntimeException("boom in listener 1");
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    ManagedDiscoveryClient.WatchHandle h2 = view.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            if (cursor.index() >= 1L) {
                                listener2SawInitial.countDown();
                            }
                            if (cursor.index() >= 2L) {
                                listener2SawUpdate.countDown();
                            }
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });
                    try {
                        Assert.assertTrue("throwing listener 1 must not prevent listener 2 from receiving snapshot",
                                listener2SawInitial.await(5, TimeUnit.SECONDS));
                        Assert.assertEquals("hub must hold exactly 1 upstream watch", 1, c5.activeWatchCount());

                        // Push a live topology update while both listeners are attached so the hub's
                        // watch fan-out loop (not only initial replay) is deterministically exercised.
                        c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR1)));
                        Assert.assertTrue("throwing listener 1 must not prevent listener 2 from receiving live update",
                                listener2SawUpdate.await(5, TimeUnit.SECONDS));
                        Assert.assertTrue("throwing listener 1 must be invoked for both initial and live projections",
                                listener1Calls.get() >= 2);
                        Assert.assertEquals("hub must still hold exactly 1 upstream watch", 1, c5.activeWatchCount());
                    } finally {
                        h1.close();
                        h2.close();
                    }

                    // Programmatic QwpQueryClient.fromManagedDiscovery with shared non-owning client + degraded aggregate health.
                    try (QwpQueryClient qc = QwpQueryClient.fromManagedDiscovery(view)
                            .withZone("eu-west-1a")
                            .withZonePolicy(QwpQueryClient.ZONE_POLICY_PREFER)
                            .withTrustStore(caPath.toString())) {
                        qc.withTarget(QwpQueryClient.TARGET_REPLICA);
                        qc.connect();
                        Assert.assertEquals(91L, executeSingleLong(qc, "SELECT 1"));
                        ConnectionHealth.Aggregate okAgg = ConnectionHealth.Aggregate.of(Collections.singletonList(qc.health()));
                        Assert.assertFalse(okAgg.isAnyDiscoveryDegraded());
                        Assert.assertEquals(0, okAgg.degradedDiscoveryCount());

                        c5.setQuorumUnavailable(true);
                        r1.disconnectAll();
                        Assert.assertEquals(91L, executeSingleLong(qc, "SELECT 1"));
                        ConnectionHealth.Aggregate degAgg = ConnectionHealth.Aggregate.of(Collections.singletonList(qc.health()));
                        Assert.assertTrue(degAgg.isAnyDiscoveryDegraded());
                        Assert.assertEquals(1, degAgg.degradedDiscoveryCount());
                    }
                }
                awaitWatches(c5, 0);
            }
        });
    }

    @Test
    public void testActiveWatchCountLinearizesWithInitialSnapshotDelivery() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("watch-count-linearization").toPath();
            CertAndKey ca = ManagedTestPki.createCa("watch-lin-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, 19443, "r1.internal", "eu-west-1a", true);

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                // Case 1: Client receives initial snapshot while server is paused inside handleWatch()
                // right after sendServerFrame() and before setting snapshotSent=true. activeWatchCount()
                // must synchronize on the WatchSession monitor and observe 1 (never 0).
                assertPostSnapshotActiveWatchCount(executor, coordCert, caPath, sR1, false, 1);

                // Case 2: Quorum becomes unavailable while server is paused right after sendServerFrame().
                // activeWatchCount() must wait for handleWatch()'s session monitor block and observe 0
                // (never a false-positive 1 during the post-send window).
                assertPostSnapshotActiveWatchCount(executor, coordCert, caPath, sR1, true, 0);
            } finally {
                executor.shutdownNow();
                Assert.assertTrue("test executor must terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    private static void assertPostSnapshotActiveWatchCount(
            ExecutorService executor,
            CertAndKey coordCert,
            Path caPath,
            DiscoveryServer sR1,
            boolean triggerQuorumUnavailable,
            int expectedCount
    ) throws Exception {
        CountDownLatch inHook = new CountDownLatch(1);
        CountDownLatch releaseHook = new CountDownLatch(1);
        AtomicBoolean inHookActive = new AtomicBoolean(true);
        AtomicBoolean hookReleased = new AtomicBoolean(false);
        try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
            c5.setState(cursor(AUTH_ID, 1L), DiscoverySnapshot.noActive("none", Collections.singletonList(sR1)));
            c5.setAfterWatchSnapshotSendHook(session -> {
                inHookActive.set(session.isActive());
                inHook.countDown();
                try {
                    hookReleased.set(releaseHook.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            String discStr = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
            DiscoveryConnectConfig discCfg = DiscoveryConnectConfig.parse(discStr);

            try (SharedDiscoveryHub hub = new SharedDiscoveryHub(discCfg)) {
                CountDownLatch snapshotReceived = new CountDownLatch(1);
                ManagedDiscoveryClient.WatchHandle h = hub.sharedClient().watch(null, new ManagedDiscoveryClient.WatchListener() {
                    @Override
                    public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        snapshotReceived.countDown();
                    }

                    @Override
                    public void onResnapshotRequired(String reason) {
                    }
                });
                try {
                    Assert.assertTrue("client must receive initial snapshot while server is paused in hook",
                            snapshotReceived.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("server must have entered post-send hook",
                            inHook.await(5, TimeUnit.SECONDS));
                    Assert.assertFalse("watch must not count as active before snapshotSent is committed",
                            inHookActive.get());

                    Future<?> quorumFuture = null;
                    if (triggerQuorumUnavailable) {
                        AtomicReference<Thread> quorumThread = new AtomicReference<>();
                        quorumFuture = executor.submit(() -> {
                            quorumThread.set(Thread.currentThread());
                            c5.setQuorumUnavailable(true);
                        });
                        final Future<?> qf = quorumFuture;
                        awaitTrue(() -> {
                            Thread t = quorumThread.get();
                            return qf.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                        }, 5_000L);
                    }

                    AtomicReference<Thread> countThread = new AtomicReference<>();
                    Future<Integer> countFuture = executor.submit(() -> {
                        countThread.set(Thread.currentThread());
                        return Integer.valueOf(c5.activeWatchCount());
                    });
                    awaitTrue(() -> {
                        Thread t = countThread.get();
                        return countFuture.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                    }, 5_000L);

                    if (quorumFuture != null) {
                        Assert.assertFalse("setQuorumUnavailable must wait for handleWatch to release session monitor",
                                quorumFuture.isDone());
                    }
                    Assert.assertFalse("activeWatchCount must wait for handleWatch to finish its session monitor block",
                            countFuture.isDone());
                    releaseHook.countDown();
                    if (quorumFuture != null) {
                        quorumFuture.get(5, TimeUnit.SECONDS);
                    }
                    Assert.assertEquals("unexpected activeWatchCount after initial snapshot delivery",
                            expectedCount, countFuture.get(5, TimeUnit.SECONDS).intValue());
                    Assert.assertTrue("post-send hook timed out before release", hookReleased.get());

                    if (!triggerQuorumUnavailable) {
                        c5.setAfterWatchSnapshotSendHook(null);
                        c5.setQuorumUnavailable(true);
                        Assert.assertEquals("closed watch must immediately stop counting as active",
                                0, c5.activeWatchCount());
                    }
                } finally {
                    releaseHook.countDown();
                    c5.setAfterWatchSnapshotSendHook(null);
                    h.close();
                }
            }
            awaitWatches(c5, 0);
        }
    }

    private static void awaitTrue(Check cond, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (cond.ok()) {
                return;
            }
            Thread.sleep(20);
        }
        Assert.fail("condition not satisfied within " + timeoutMs + "ms");
    }

    private static void awaitWatches(TestC5DiscoveryServer c5, int expected) throws InterruptedException {
        awaitTrue(() -> c5.activeWatchCount() == expected, 5_000L);
    }

    private static ManagedCursor cursor(String authId, long index) {
        return new ManagedCursor(authId, DB_ID, 1L, 1L, index);
    }

    private static long executePooledSingleLong(Query q, String sql) throws InterruptedException {
        AtomicLong result = new AtomicLong(-1L);
        AtomicReference<String> error = new AtomicReference<>();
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

    private static long executeSingleLong(QwpQueryClient client, String sql) {
        AtomicLong result = new AtomicLong(-1L);
        AtomicReference<String> error = new AtomicReference<>();
        client.execute(sql, new QwpColumnBatchHandler() {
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
        });
        if (error.get() != null) {
            Assert.fail("query failed: " + error.get());
        }
        return result.get();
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
        return new DiscoveryServer(
                nodeId, gen, rev, DiscoveryServerRole.PRIMARY, "wss://127.0.0.1:" + port, tlsId, zone, ready);
    }

    private static DiscoveryServer replica(String nodeId, long gen, long rev, int port, String tlsId, String zone, boolean ready) {
        return new DiscoveryServer(
                nodeId, gen, rev, DiscoveryServerRole.REPLICA, "wss://127.0.0.1:" + port, tlsId, zone, ready);
    }

    @Test
    public void testQwpWebSocketSenderSfDirRidesPlannedUpgradeWithZeroLostDurableAcksAndFastRebind() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("sf-planned-upgrade").toPath();
            Path sfDir = tmp.newFolder("sf-planned-upgrade-spool").toPath();
            CertAndKey ca = ManagedTestPki.createCa("upgrade-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey p2Cert = ManagedTestPki.issueLeaf(ca, "p2", new String[]{"p2.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer pGen1 = new TestManagedQwpQueryServer(
                         p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer pGen2 = new TestManagedQwpQueryServer(
                         p2Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer replica1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 301L, "metrics")) {

                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, pGen1.getPort(), "p1.internal");
                pGen1.setExpectedBinding(b1.base64UrlBinding());
                DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, pGen1.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, replica1.getPort(), "r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));

                // Configure large normal backoff ceiling (5s) so only the 200ms +/- 50ms planned_upgrade
                // cadence can keep retries tight across a >1s planned upgrade window.
                String senderCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";sf_dir=" + sfDir.toAbsolutePath()
                        + ";reconnect_initial_backoff_millis=100;reconnect_max_backoff_millis=5000;"
                        + "auto_flush_rows=10000;auto_flush_interval=60000;";
                String queryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=any;";

                final List<Long> plannedUpgradeLookupNanos = new CopyOnWriteArrayList<>();
                final AtomicBoolean inPlannedUpgrade = new AtomicBoolean(false);
                final CountDownLatch threePlannedLookups = new CountDownLatch(3);
                c5.setOnLookupHook(() -> {
                    if (inPlannedUpgrade.get()) {
                        plannedUpgradeLookupNanos.add(Long.valueOf(System.nanoTime()));
                        threePlannedLookups.countDown();
                    }
                });

                List<ILoggingEvent> loopLogs = TestUtils.captureLog(CursorWebSocketSendLoop.class, Level.INFO, () -> {
                    try (Sender sender = Sender.fromConfig(senderCfg);
                         QwpQueryClient reader = QwpQueryClient.fromConfig(queryCfg)) {
                        reader.connect();
                        Assert.assertTrue("coordinator must see ?caps=planned_upgrade", c5.lastClientPlannedUpgradeCap());
                        Assert.assertEquals("/v1/discovery?caps=planned_upgrade", c5.lastUpgradeRequestTarget());

                        // 1. Write initial batch to P(gen=1) and wait for durable ACK.
                        sender.table("metrics").longColumn("seq", 1L).at(1_000_000L, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.assertTrue("initial batch must durably ACK on P(g)", sender.drain(5_000L));
                        int framesOnGen1 = pGen1.writeFramesReceived();
                        Assert.assertTrue("expected >= 1 write frame on P(g), got " + framesOnGen1, framesOnGen1 >= 1);

                        // 2. Enter §6.1 Step B: Head::Quiesce -> NoActive { reason: "planned_upgrade" } & P(g) shuts down.
                        inPlannedUpgrade.set(true);
                        c5.setState(
                                cursor(AUTH_ID, 2L),
                                DiscoverySnapshot.noActive(PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1))
                        );
                        pGen1.disconnectAll();

                        // Keep writing and flushing into sf_dir during planned_upgrade: zero exceptions!
                        for (long seq = 2L; seq <= 6L; seq++) {
                            sender.table("metrics").longColumn("seq", seq).at(seq * 1_000_000L, ChronoUnit.MICROS);
                            sender.flush();
                            // Reads on healthy replica stay 100% uninterrupted during Primary upgrade!
                            Assert.assertEquals(301L, executeSingleLong(reader, "SELECT 1"));
                        }

                        // Wait deterministically via latch for >= 3 tight lookup retries during planned_upgrade.
                        Assert.assertTrue("expected >= 3 tight lookup retries during planned_upgrade",
                                threePlannedLookups.await(5, TimeUnit.SECONDS));
                        for (int i = 1; i < Math.min(plannedUpgradeLookupNanos.size(), 4); i++) {
                            long gapMs = TimeUnit.NANOSECONDS.toMillis(
                                    plannedUpgradeLookupNanos.get(i).longValue() - plannedUpgradeLookupNanos.get(i - 1).longValue());
                            Assert.assertTrue("planned_upgrade retry gap " + i + " too short: " + gapMs + "ms", gapMs >= 130L);
                            Assert.assertTrue("planned_upgrade retry gap " + i + " must stay tight (< 380ms), got " + gapMs + "ms", gapMs < 380L);
                        }

                        // 3. Publish Active P(gen=2) and measure rebind + durable ACK drain!
                        ManagedBinding b2 = makeBinding(NODE_P1, 2L, 2L, pGen2.getPort(), "p2.internal");
                        pGen2.setExpectedBinding(b2.base64UrlBinding());
                        DiscoveryServer sP2 = primary(NODE_P1, 2L, 2L, pGen2.getPort(), "p2.internal", "eu-west-1a", true);
                        inPlannedUpgrade.set(false);
                        long activePublishedNanos = System.nanoTime();
                        c5.setState(cursor(AUTH_ID, 3L), new DiscoverySnapshot(
                                PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));

                        // Wait for all 5 buffered sf_dir batches to replay and durably ACK on P(g+1).
                        Assert.assertTrue("buffered sf_dir rows must durably ACK on P(g+1)", sender.drain(5_000L));
                        long drainElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - activePublishedNanos);
                        Assert.assertTrue(
                                "expected P(g+1) reconnect & drain quickly (< 1500ms including TLS/SF replay), got " + drainElapsedMs + "ms",
                                drainElapsedMs < 1_500L
                        );
                        // Post-upgrade write also lands cleanly on P(g+1).
                        sender.table("metrics").longColumn("seq", 7L).at(7_000_000L, ChronoUnit.MICROS);
                        sender.flush();
                        Assert.assertTrue("post-upgrade batch must durably ACK on P(g+1)", sender.drain(5_000L));

                        // Zero lost batches: 1 on P(g) + 5 buffered during upgrade + 1 post-upgrade = 7 total write frames.
                        Assert.assertEquals("all 5 buffered + 1 post-upgrade batches must land on P(g+1)", 6, pGen2.writeFramesReceived());
                        Assert.assertEquals(framesOnGen1, pGen1.writeFramesReceived());
                    }
                });

                boolean sawPlannedUpgradeInfo = false;
                for (ILoggingEvent ev : loopLogs) {
                    Assert.assertNotEquals("CursorWebSocketSendLoop must not log ERROR during planned_upgrade: " + ev.getFormattedMessage(),
                            Level.ERROR, ev.getLevel());
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                        sawPlannedUpgradeInfo = true;
                    }
                }
                Assert.assertTrue("expected INFO log for planned_upgrade in CursorWebSocketSendLoop", sawPlannedUpgradeInfo);
            }
        });
    }

    @Test
    public void testPreWaveULegacyCoordinator400FallbackEndToEndWithQuestDbHub() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("pre-wave-u-e2e").toPath();
            CertAndKey ca = ManagedTestPki.createCa("legacy-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer legacyC5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                         p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 301L, "metrics")) {
                // Simulate pre-Wave-U coordinator rejecting any query string on /v1/discovery with 400 invalid_message.
                legacyC5.setRejectQueryParams(true);
                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal");
                p1.setExpectedBinding(b1.base64UrlBinding());
                DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                legacyC5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));

                String cfg = "wss::discovery=127.0.0.1:" + legacyC5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=any;";
                try (QuestDB db = QuestDB.connect(cfg)) {
                    awaitWatches(legacyC5, 1);
                    Assert.assertEquals("/v1/discovery", legacyC5.lastUpgradeRequestTarget());
                    Assert.assertFalse(legacyC5.lastClientPlannedUpgradeCap());
                    try (Sender sender = db.borrowSender()) {
                        sender.table("metrics").longColumn("v", 42L).at(1_000_000L, ChronoUnit.MICROS);
                        Assert.assertTrue(sender.drain(5_000L));
                    }
                    try (Query q = db.borrowQuery()) {
                        Assert.assertEquals(301L, executePooledSingleLong(q, "SELECT 1"));
                    }
                    Assert.assertTrue(p1.writeFramesReceived() >= 1);

                    // T7: verify pre-Wave-U fallback client without ?caps=planned_upgrade receives "shutdown"
                    // (not "planned_upgrade") when server projects planned_upgrade for non-opting clients.
                    legacyC5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                    try (CoordinatorDiscoveryClient legacyClient = new CoordinatorDiscoveryClient(
                            io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig.fromConnectString(cfg))) {
                        ManagedDiscoveryClient.LookupResult projected = legacyClient.lookupFresh(5_000L);
                        Assert.assertTrue("legacy lookup must succeed with NoActive", projected.isNoActive());
                        Assert.assertEquals("non-opting client must see shutdown projection", "shutdown", projected.reason());
                        Assert.assertFalse(projected.isPlannedUpgrade());
                    }
                }
            }
        });
    }

    @Test
    public void testConnectWithRetryPlannedUpgradeCadenceAnd30sReversionToExponentialBackoff() throws Exception {
        final AtomicLong fakeNowNanos = new AtomicLong(0L);
        final AtomicInteger attemptCounter = new AtomicInteger();
        final List<Long> sleepIntervalsMs = new CopyOnWriteArrayList<>();
        final AtomicLong lastAttemptWallNanos = new AtomicLong();

        List<ILoggingEvent> logs = TestUtils.captureLog(CursorWebSocketSendLoop.class, Level.INFO, () -> {
            try {
                CursorWebSocketSendLoop.connectWithRetry(
                        () -> {
                            int n = attemptCounter.incrementAndGet();
                            long wallNow = System.nanoTime();
                            if (n > 1) {
                                sleepIntervalsMs.add(Long.valueOf(TimeUnit.NANOSECONDS.toMillis(wallNow - lastAttemptWallNanos.get())));
                            }
                            lastAttemptWallNanos.set(wallNow);
                            if (n <= 2) {
                                // Within 30s planned upgrade window (t=0s, t=5s): must stay tight 200ms +/- 50ms,
                                // even though initialBackoffMillis=400ms > 250ms!
                                fakeNowNanos.set(TimeUnit.SECONDS.toNanos(n == 1 ? 0L : 5L));
                                throw new QwpManagedDiscoveryUnavailableException(
                                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                        PrimaryProjection.REASON_PLANNED_UPGRADE,
                                        "no active primary published (planned_upgrade)"
                                );
                            }
                            if (n == 3) {
                                // Jump past 30s planned upgrade window (t=31s): must revert to normal exponential backoff
                                // starting at initialBackoffMillis=400ms (400..800ms, NOT already doubled to 1600ms)!
                                fakeNowNanos.set(TimeUnit.SECONDS.toNanos(31L));
                                throw new QwpManagedDiscoveryUnavailableException(
                                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                        PrimaryProjection.REASON_PLANNED_UPGRADE,
                                        "no active primary published (planned_upgrade)"
                                );
                            }
                            if (n == 4) {
                                // Second post-expiry attempt (t=32s): exponential backoff must now double to 800..1600ms!
                                fakeNowNanos.set(TimeUnit.SECONDS.toNanos(32L));
                                throw new QwpManagedDiscoveryUnavailableException(
                                        QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                        PrimaryProjection.REASON_PLANNED_UPGRADE,
                                        "no active primary published (planned_upgrade)"
                                );
                            }
                            // Stop cleanly by advancing fake clock past budget (60s) on attempt 5.
                            fakeNowNanos.set(TimeUnit.SECONDS.toNanos(61L));
                            throw new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                    PrimaryProjection.REASON_PLANNED_UPGRADE,
                                    "no active primary published (planned_upgrade)"
                            );
                        },
                        60_000L,
                        400L,
                        2_000L,
                        "planned-upgrade-test",
                        fakeNowNanos::get
                );
                Assert.fail("expected budget exhaustion after fake clock jumped past 60s");
            } catch (RuntimeException expected) {
                Assert.assertTrue(expected.getMessage().contains("planned-upgrade-test failed"));
            }
        });

        Assert.assertEquals(4, sleepIntervalsMs.size());
        // Attempts 1->2 and 2->3 occurred within the 30s window: tight 200ms +/- 50ms (strictly < 350ms, below initial 400ms).
        Assert.assertTrue("attempt 1->2 must use tight 200ms +/- 50ms cadence, got " + sleepIntervalsMs.get(0) + "ms",
                sleepIntervalsMs.get(0).longValue() >= 130L && sleepIntervalsMs.get(0).longValue() < 350L);
        Assert.assertTrue("attempt 2->3 must use tight 200ms +/- 50ms cadence, got " + sleepIntervalsMs.get(1) + "ms",
                sleepIntervalsMs.get(1).longValue() >= 130L && sleepIntervalsMs.get(1).longValue() < 350L);
        // Attempt 3->4 at t=31s: reverted to initialBackoffMillis=400ms (jitter [400, 800)ms; backoff did NOT escalate during 30s).
        Assert.assertTrue("attempt 3->4 after 30s must start at initial backoff [380, 950]ms, got " + sleepIntervalsMs.get(2) + "ms",
                sleepIntervalsMs.get(2).longValue() >= 380L && sleepIntervalsMs.get(2).longValue() <= 950L);
        // Attempt 4->5 at t=32s: exponential backoff doubled to 800ms ([800, 1600)ms).
        Assert.assertTrue("attempt 4->5 must escalate exponentially (>= 750ms), got " + sleepIntervalsMs.get(3) + "ms",
                sleepIntervalsMs.get(3).longValue() >= 750L);

        boolean sawInfo = false;
        for (ILoggingEvent ev : logs) {
            Assert.assertNotEquals("must never log ERROR during planned_upgrade", Level.ERROR, ev.getLevel());
            Assert.assertNotEquals("must never log WARN during planned_upgrade", Level.WARN, ev.getLevel());
            if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                sawInfo = true;
            }
        }
        Assert.assertTrue("expected INFO log on planned_upgrade in connectWithRetry", sawInfo);

        // Disabled backoff (initialBackoffMillis == 0L) must NOT sleep 200ms during planned_upgrade!
        final AtomicLong zeroClock = new AtomicLong(0L);
        final AtomicInteger zeroAttempts = new AtomicInteger();
        long zeroStartNanos = System.nanoTime();
        try {
            CursorWebSocketSendLoop.connectWithRetry(
                    () -> {
                        if (zeroAttempts.incrementAndGet() >= 4) {
                            zeroClock.set(TimeUnit.SECONDS.toNanos(10L));
                        }
                        throw new QwpManagedDiscoveryUnavailableException(
                                QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                PrimaryProjection.REASON_PLANNED_UPGRADE,
                                "no active primary published (planned_upgrade)"
                        );
                    },
                    5_000L,
                    0L,
                    0L,
                    "planned-upgrade-zero-backoff",
                    zeroClock::get
            );
            Assert.fail("expected budget exhaustion");
        } catch (RuntimeException expected) {
            Assert.assertTrue(expected.getMessage().contains("planned-upgrade-zero-backoff failed"));
        }
        long zeroElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - zeroStartNanos);
        Assert.assertTrue("disabled backoff (0ms) must not sleep 200ms, got " + zeroElapsedMs + "ms", zeroElapsedMs < 120L);
    }

    @Test
    public void testSharedDiscoveryHubPlannedUpgradeInfoLoggingAndRestoration() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("hub-planned-upgrade").toPath();
            CertAndKey ca = ManagedTestPki.createCa("hub-upgrade-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey p2Cert = ManagedTestPki.issueLeaf(ca, "p2", new String[]{"p2.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                         p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer p2 = new TestManagedQwpQueryServer(
                         p2Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 200L, "metrics");
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 301L, "metrics")) {
                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal");
                p1.setExpectedBinding(b1.base64UrlBinding());
                DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);
                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=any;";
                List<ILoggingEvent> hubLogs = TestUtils.captureLog(SharedDiscoveryHub.class, Level.INFO, () -> {
                    try (QuestDB db = QuestDB.connect(cfg)) {
                        awaitWatches(c5, 1);
                        try (Query q = db.borrowQuery()) {
                            Assert.assertEquals(301L, executePooledSingleLong(q, "SELECT 1"));
                        }
                        // Synchronize deterministically on SharedDiscoveryHub's plannedUpgradeActive flag
                        // instead of arbitrary Thread.sleep pauses.
                        SharedDiscoveryHub hub = ((io.questdb.client.impl.QuestDBImpl) db).getSharedDiscoveryHubForTesting();
                        java.lang.reflect.Field hubPlannedField = SharedDiscoveryHub.class.getDeclaredField("plannedUpgradeActive");
                        hubPlannedField.setAccessible(true);

                        // Transition Active -> planned_upgrade -> Active via shared watch!
                        c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive(
                                PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                        p1.disconnectAll();
                        long d1 = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                        while (!hubPlannedField.getBoolean(hub) && System.nanoTime() < d1) {
                            Thread.sleep(5L);
                        }
                        Assert.assertTrue("SharedDiscoveryHub must observe planned_upgrade entry", hubPlannedField.getBoolean(hub));

                        ManagedBinding b2 = makeBinding(NODE_P1, 2L, 2L, p2.getPort(), "p2.internal");
                        p2.setExpectedBinding(b2.base64UrlBinding());
                        DiscoveryServer sP2 = primary(NODE_P1, 2L, 2L, p2.getPort(), "p2.internal", "eu-west-1a", true);
                        c5.setState(cursor(AUTH_ID, 3L), new DiscoverySnapshot(
                                PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                        long d2 = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                        while (hubPlannedField.getBoolean(hub) && System.nanoTime() < d2) {
                            Thread.sleep(5L);
                        }
                        Assert.assertFalse("SharedDiscoveryHub must observe active primary restoration", hubPlannedField.getBoolean(hub));
                        try (Sender sender = db.borrowSender()) {
                            sender.table("metrics").longColumn("v", 99L).at(1_000_000L, ChronoUnit.MICROS);
                            sender.flush();
                            Assert.assertTrue(sender.drain(5_000L));
                        }
                        long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                        while (p2.writeFramesReceived() < 1 && System.nanoTime() < waitDeadline) {
                            Thread.sleep(10L);
                        }
                        Assert.assertTrue("expected >= 1 write frame on p2, got " + p2.writeFramesReceived(),
                                p2.writeFramesReceived() >= 1);
                    }
                });

                boolean sawEntry = false;
                boolean sawRestored = false;
                for (ILoggingEvent ev : hubLogs) {
                    Assert.assertNotEquals("SharedDiscoveryHub must never log ERROR: " + ev.getFormattedMessage(),
                            Level.ERROR, ev.getLevel());
                    Assert.assertNotEquals("SharedDiscoveryHub must never log WARN: " + ev.getFormattedMessage(),
                            Level.WARN, ev.getLevel());
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                        sawEntry = true;
                    }
                    if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("active primary restored")) {
                        sawRestored = true;
                    }
                }
                Assert.assertTrue("SharedDiscoveryHub must log INFO on planned_upgrade entry", sawEntry);
                Assert.assertTrue("SharedDiscoveryHub must log INFO on active primary restoration", sawRestored);
            }
        });
    }

    @Test
    public void testCursorWebSocketSendLoopConnectWalkPlannedUpgrade30sExpiry() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicLong fakeNowNanos = new AtomicLong(0L);
            final AtomicInteger attempts = new AtomicInteger();
            final List<Long> sleepIntervalsMs = new CopyOnWriteArrayList<>();
            final AtomicLong lastAttemptWallNanos = new AtomicLong();
            final CountDownLatch reachedFive = new CountDownLatch(1);

            List<ILoggingEvent> logs = TestUtils.captureLog(CursorWebSocketSendLoop.class, Level.INFO, () -> {
                try (CursorSendEngine engine = new CursorSendEngine(
                        tmp.newFolder("connect-walk-planned-upgrade").getAbsolutePath(), 16_384)) {
                    CursorWebSocketSendLoop.ReconnectFactory factory = () -> {
                        int n = attempts.incrementAndGet();
                        long wallNow = System.nanoTime();
                        if (n > 1) {
                            sleepIntervalsMs.add(Long.valueOf(TimeUnit.NANOSECONDS.toMillis(wallNow - lastAttemptWallNanos.get())));
                        }
                        lastAttemptWallNanos.set(wallNow);
                        if (n <= 2) {
                            fakeNowNanos.set(TimeUnit.SECONDS.toNanos(n == 1 ? 0L : 5L));
                        } else if (n == 3) {
                            fakeNowNanos.set(TimeUnit.SECONDS.toNanos(31L));
                        } else if (n == 4) {
                            fakeNowNanos.set(TimeUnit.SECONDS.toNanos(32L));
                        } else {
                            reachedFive.countDown();
                            // Sleep briefly until loop.close() stops connectWalk cleanly.
                            Thread.sleep(50L);
                        }
                        throw new QwpManagedDiscoveryUnavailableException(
                                QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                PrimaryProjection.REASON_PLANNED_UPGRADE,
                                "no active primary published (planned_upgrade)"
                        );
                    };
                    try (CursorWebSocketSendLoop loop = new CursorWebSocketSendLoop(
                            null,
                            engine,
                            0L,
                            factory,
                            400L,
                            2_000L
                    )) {
                        loop.setNanoClockForTest(fakeNowNanos::get);
                        loop.start();
                        Assert.assertTrue("connectWalk must reach 5 attempts", reachedFive.await(10, TimeUnit.SECONDS));
                    }
                }
            });

            Assert.assertTrue("expected >= 4 sleep intervals, got " + sleepIntervalsMs.size(), sleepIntervalsMs.size() >= 4);
            Assert.assertTrue("attempt 1->2 must stay tight [130, 350]ms, got " + sleepIntervalsMs.get(0) + "ms",
                    sleepIntervalsMs.get(0).longValue() >= 130L && sleepIntervalsMs.get(0).longValue() < 350L);
            Assert.assertTrue("attempt 2->3 must stay tight [130, 350]ms, got " + sleepIntervalsMs.get(1) + "ms",
                    sleepIntervalsMs.get(1).longValue() >= 130L && sleepIntervalsMs.get(1).longValue() < 350L);
            Assert.assertTrue("attempt 3->4 after 30s must revert to initial backoff [380, 950]ms, got " + sleepIntervalsMs.get(2) + "ms",
                    sleepIntervalsMs.get(2).longValue() >= 380L && sleepIntervalsMs.get(2).longValue() <= 950L);
            Assert.assertTrue("attempt 4->5 must escalate exponentially (>= 750ms), got " + sleepIntervalsMs.get(3) + "ms",
                    sleepIntervalsMs.get(3).longValue() >= 750L);

            boolean sawInfo = false;
            for (ILoggingEvent ev : logs) {
                Assert.assertNotEquals("connectWalk must not log ERROR: " + ev.getFormattedMessage(), Level.ERROR, ev.getLevel());
                if (ev.getLevel() == Level.WARN && ev.getFormattedMessage().contains("discovery")) {
                    Assert.fail("connectWalk must not log WARN for planned_upgrade discovery: " + ev.getFormattedMessage());
                }
                if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                    sawInfo = true;
                }
            }
            Assert.assertTrue("expected INFO log on planned_upgrade in connectWalk", sawInfo);

            // T2: Disabled backoff (reconnectInitialBackoffMillis == 0L) in connectWalk must NOT sleep 200ms!
            final AtomicInteger zeroWalkAttempts = new AtomicInteger();
            final CountDownLatch zeroWalkDone = new CountDownLatch(1);
            long zeroWalkStartNanos = System.nanoTime();
            try (CursorSendEngine engine2 = new CursorSendEngine(
                    tmp.newFolder("connect-walk-zero-backoff").getAbsolutePath(), 16_384)) {
                try (CursorWebSocketSendLoop loop2 = new CursorWebSocketSendLoop(
                        null,
                        engine2,
                        0L,
                        () -> {
                            if (zeroWalkAttempts.incrementAndGet() >= 4) {
                                zeroWalkDone.countDown();
                                Thread.sleep(20L);
                            }
                            throw new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                    PrimaryProjection.REASON_PLANNED_UPGRADE,
                                    "no active primary published (planned_upgrade)"
                            );
                        },
                        0L,
                        0L
                )) {
                    loop2.start();
                    Assert.assertTrue("connectWalk 0ms backoff must reach 4 attempts promptly", zeroWalkDone.await(5, TimeUnit.SECONDS));
                }
            }
            long zeroWalkElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - zeroWalkStartNanos);
            Assert.assertTrue("connectWalk disabled backoff (0ms) must not sleep 200ms, got " + zeroWalkElapsedMs + "ms",
                    zeroWalkElapsedMs < 150L);
        });
    }

    @Test
    public void testQwpQueryClientPlannedUpgradeFastReplicaFailoverTargetPrimaryRetryAndWatchRace() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("qwp-query-planned-upgrade").toPath();
            CertAndKey ca = ManagedTestPki.createCa("query-upgrade-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            CertAndKey p1Cert = ManagedTestPki.issueLeaf(ca, "p1", new String[]{"p1.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey p2Cert = ManagedTestPki.issueLeaf(ca, "p2", new String[]{"p2.internal"}, null, new String[]{"127.0.0.1"});
            CertAndKey r1Cert = ManagedTestPki.issueLeaf(ca, "r1", new String[]{"r1.internal"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestManagedQwpQueryServer p1 = new TestManagedQwpQueryServer(
                         p1Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 100L, "metrics");
                 TestManagedQwpQueryServer p2 = new TestManagedQwpQueryServer(
                         p2Cert, "prod", NODE_P1, QwpEgressMsgKind.ROLE_PRIMARY, "eu-west-1a", 200L, "metrics");
                 TestManagedQwpQueryServer r1 = new TestManagedQwpQueryServer(
                         r1Cert, "prod", NODE_R1, QwpEgressMsgKind.ROLE_REPLICA, "eu-west-1a", 301L, "metrics")) {
                ManagedBinding b1 = makeBinding(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal");
                DiscoveryServer sP1 = primary(NODE_P1, 1L, 1L, p1.getPort(), "p1.internal", "eu-west-1a", true);
                DiscoveryServer sR1 = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", true);

                // Part A (C4a + T5): target=any with failover_backoff_max_ms=20ms failing over to healthy replica during
                // planned_upgrade MUST NOT be slowed down to 150..250ms! Wait for watch to activate plannedUpgradeWindowActive
                // BEFORE disconnecting p1, and measure pure backoff sleep (afterFailoverCleanupHook -> onLookupHook) so TLS
                // jitter cannot cause CI flakiness and a C4a regression is deterministically caught!
                c5.setState(cursor(AUTH_ID, 1L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Collections.singletonList(sP1)));
                String anyCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=any;failover=on;failover_backoff_initial_ms=10;failover_backoff_max_ms=20;";
                try (QwpQueryClient anyClient = QwpQueryClient.fromConfig(anyCfg)) {
                    anyClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(anyClient, "SELECT 1"));
                    java.lang.reflect.Field winField = QwpQueryClient.class.getDeclaredField("plannedUpgradeWindowActive");
                    winField.setAccessible(true);
                    java.lang.reflect.Field stateLockFieldA = QwpQueryClient.class.getDeclaredField("discoveryStateLock");
                    stateLockFieldA.setAccessible(true);
                    java.lang.reflect.Field cleanupHookField = QwpQueryClient.class.getDeclaredField("afterFailoverCleanupHook");
                    cleanupHookField.setAccessible(true);
                    final AtomicLong cleanupDoneNanos = new AtomicLong();
                    final AtomicLong firstLookupAfterCleanupNanos = new AtomicLong();
                    cleanupHookField.set(anyClient, (Runnable) () -> cleanupDoneNanos.set(System.nanoTime()));
                    c5.setOnLookupHook(() -> {
                        if (cleanupDoneNanos.get() > 0L) {
                            firstLookupAfterCleanupNanos.compareAndSet(0L, System.nanoTime());
                        }
                    });
                    final AtomicBoolean droppedOnce = new AtomicBoolean(false);
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedOnce.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 2L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            // Synchronize on watch delivery so plannedUpgradeWindowActive is GUARANTEED true before backoff!
                            long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                            while (System.nanoTime() < waitEnd) {
                                try {
                                    synchronized (stateLockFieldA.get(anyClient)) {
                                        if (winField.getBoolean(anyClient)) {
                                            break;
                                        }
                                    }
                                    Thread.sleep(2L);
                                } catch (Exception ignored) {
                                    break;
                                }
                            }
                            p1.disconnectAll();
                        }
                    });
                    long val = executeSingleLong(anyClient, "SELECT 1");
                    Assert.assertEquals("target=any must fail over to healthy replica R1", 301L, val);
                    Assert.assertTrue("afterFailoverCleanupHook and lookup must both have run",
                            cleanupDoneNanos.get() > 0L && firstLookupAfterCleanupNanos.get() >= cleanupDoneNanos.get());
                    long pureBackoffMs = TimeUnit.NANOSECONDS.toMillis(firstLookupAfterCleanupNanos.get() - cleanupDoneNanos.get());
                    Assert.assertTrue("healthy-replica failover backoff must stay < 100ms (got " + pureBackoffMs + "ms)",
                            pureBackoffMs < 100L);
                } finally {
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                }

                // Part B (C4b + cadence + INFO logs): target=primary rides planned_upgrade across multiple 200ms +/- 50ms
                // retries and transparently replays on P(g+1) once Active is published!
                c5.setState(cursor(AUTH_ID, 3L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                String primaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=on;failover_backoff_initial_ms=50;"
                        + "failover_backoff_max_ms=5000;failover_max_duration_ms=5000;";
                final AtomicInteger plannedLookups = new AtomicInteger();
                final List<Long> queryPlannedLookupNanos = new CopyOnWriteArrayList<>();
                final AtomicBoolean inUpgrade = new AtomicBoolean(false);
                final ManagedBinding b2 = makeBinding(NODE_P1, 2L, 2L, p2.getPort(), "p2.internal");
                final DiscoveryServer sP2 = primary(NODE_P1, 2L, 2L, p2.getPort(), "p2.internal", "eu-west-1a", true);
                final ExecutorService bg = Executors.newSingleThreadExecutor();
                try {
                    c5.setOnLookupHook(() -> {
                        if (inUpgrade.get()) {
                            queryPlannedLookupNanos.add(Long.valueOf(System.nanoTime()));
                            if (plannedLookups.incrementAndGet() == 3) {
                                inUpgrade.set(false);
                                bg.submit(() -> c5.setState(cursor(AUTH_ID, 5L), new DiscoverySnapshot(
                                        PrimaryProjection.active(b2), Arrays.asList(sP2, sR1))));
                            }
                        }
                    });
                    List<ILoggingEvent> qLogs = TestUtils.captureLog(QwpQueryClient.class, Level.INFO, () -> {
                        try (QwpQueryClient primaryClient = QwpQueryClient.fromConfig(primaryCfg)) {
                            primaryClient.connect();
                            Assert.assertEquals(100L, executeSingleLong(primaryClient, "SELECT 1"));
                            final AtomicBoolean dropped = new AtomicBoolean(false);
                            p1.setBeforeQueryReplyHook(() -> {
                                if (dropped.compareAndSet(false, true)) {
                                    inUpgrade.set(true);
                                    c5.setState(cursor(AUTH_ID, 4L), DiscoverySnapshot.noActive(
                                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                                    p1.disconnectAll();
                                }
                            });
                            long val = executeSingleLong(primaryClient, "SELECT 1");
                            Assert.assertEquals("target=primary must retry through planned_upgrade and replay on P(g+1)", 200L, val);
                            Assert.assertTrue("expected >= 3 discovery lookups during planned_upgrade, got " + plannedLookups.get(),
                                    plannedLookups.get() >= 3);
                            for (int i = 1; i < Math.min(queryPlannedLookupNanos.size(), 3); i++) {
                                long gapMs = TimeUnit.NANOSECONDS.toMillis(
                                        queryPlannedLookupNanos.get(i).longValue() - queryPlannedLookupNanos.get(i - 1).longValue());
                                Assert.assertTrue("QwpQueryClient planned_upgrade retry gap " + i + " too short: " + gapMs + "ms",
                                        gapMs >= 130L);
                                Assert.assertTrue("QwpQueryClient planned_upgrade retry gap " + i + " too long: " + gapMs + "ms",
                                        gapMs < 400L);
                            }

                            // Part C (C3 race regression): verify stale planned_upgrade cursor cannot overwrite newer Active cursor!
                            java.lang.reflect.Field activeField = QwpQueryClient.class.getDeclaredField("plannedUpgradeActive");
                            activeField.setAccessible(true);
                            java.lang.reflect.Field windowField = QwpQueryClient.class.getDeclaredField("plannedUpgradeWindowActive");
                            windowField.setAccessible(true);
                            java.lang.reflect.Field stateLockField = QwpQueryClient.class.getDeclaredField("discoveryStateLock");
                            stateLockField.setAccessible(true);
                            java.lang.reflect.Method updateMethod = QwpQueryClient.class.getDeclaredMethod(
                                    "updatePlannedUpgradeStateLocked", ManagedCursor.class, DiscoverySnapshot.class, long.class);
                            updateMethod.setAccessible(true);
                            Object lock = stateLockField.get(primaryClient);
                            synchronized (lock) {
                                int staleTransition = ((Integer) updateMethod.invoke(
                                        primaryClient,
                                        cursor(AUTH_ID, 4L),
                                        DiscoverySnapshot.noActive(PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)),
                                        System.nanoTime()
                                )).intValue();
                                Assert.assertEquals("stale planned_upgrade cursor must be ignored after Active(c5)", 0, staleTransition);
                                Assert.assertFalse("plannedUpgradeActive must stay false", activeField.getBoolean(primaryClient));
                                Assert.assertFalse("plannedUpgradeWindowActive must stay false", windowField.getBoolean(primaryClient));
                            }
                        } finally {
                            p1.setBeforeQueryReplyHook(null);
                        }
                    });
                    boolean sawEntry = false;
                    boolean sawRestored = false;
                    for (ILoggingEvent ev : qLogs) {
                        Assert.assertNotEquals("QwpQueryClient must not log ERROR: " + ev.getFormattedMessage(),
                                Level.ERROR, ev.getLevel());
                        if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("planned primary upgrade")) {
                            sawEntry = true;
                        }
                        if (ev.getLevel() == Level.INFO && ev.getFormattedMessage().contains("active primary restored")) {
                            sawRestored = true;
                        }
                    }
                    Assert.assertTrue("QwpQueryClient must log INFO on planned_upgrade entry", sawEntry);
                    Assert.assertTrue("QwpQueryClient must log INFO on active primary restored", sawRestored);
                } finally {
                    c5.setOnLookupHook(null);
                    bg.shutdownNow();
                }

                // Part D (P2-1): Watch delivers NoActive(planned_upgrade) BEFORE P(g) disconnects (idle client ->
                // reconnectNeeded = true -> pre-execute !connected path) — next execute() MUST ride planned_upgrade
                // and succeed on P(g+1)!
                c5.setState(cursor(AUTH_ID, 6L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final ExecutorService bgD = Executors.newSingleThreadExecutor();
                try (QwpQueryClient idlePrimary = QwpQueryClient.fromConfig(primaryCfg)) {
                    idlePrimary.connect();
                    Assert.assertEquals(100L, executeSingleLong(idlePrimary, "SELECT 1"));
                    java.lang.reflect.Field reconnectNeededField = QwpQueryClient.class.getDeclaredField("reconnectNeeded");
                    reconnectNeededField.setAccessible(true);
                    c5.setState(cursor(AUTH_ID, 7L), DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                    long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (!reconnectNeededField.getBoolean(idlePrimary) && System.nanoTime() < waitEnd) {
                        Thread.sleep(5L);
                    }
                    Assert.assertTrue("watch must mark reconnectNeeded before P(g) closes", reconnectNeededField.getBoolean(idlePrimary));
                    final AtomicInteger preExecLookups = new AtomicInteger();
                    c5.setOnLookupHook(() -> {
                        if (preExecLookups.incrementAndGet() == 2) {
                            bgD.submit(() -> c5.setState(cursor(AUTH_ID, 8L), new DiscoverySnapshot(
                                    PrimaryProjection.active(b2), Arrays.asList(sP2, sR1))));
                        }
                    });
                    long valD = executeSingleLong(idlePrimary, "SELECT 1");
                    Assert.assertEquals("watch-first pre-execute reconnect must ride planned_upgrade to P(g+1)", 200L, valD);
                    Assert.assertTrue("expected >= 2 retries on pre-execute path", preExecLookups.get() >= 2);
                } finally {
                    c5.setOnLookupHook(null);
                    bgD.shutdownNow();
                }

                // Part E (P2-3): cancel() during planned_upgrade retry unwinds promptly (< 1000ms) with STATUS_CANCELLED!
                c5.setState(cursor(AUTH_ID, 9L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final ExecutorService bgE = Executors.newSingleThreadExecutor();
                try (QwpQueryClient cancelClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    cancelClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(cancelClient, "SELECT 1"));
                    final AtomicBoolean droppedE = new AtomicBoolean(false);
                    final CountDownLatch enteredPlanned = new CountDownLatch(1);
                    c5.setOnLookupHook(() -> {
                        if (droppedE.get()) {
                            enteredPlanned.countDown();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedE.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 10L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            p1.disconnectAll();
                        }
                    });
                    final AtomicReference<Byte> cancelStatus = new AtomicReference<>();
                    final AtomicReference<String> cancelMsg = new AtomicReference<>();
                    Future<?> cancelFuture = bgE.submit(() -> {
                        try {
                            if (enteredPlanned.await(5, TimeUnit.SECONDS)) {
                                cancelClient.cancel();
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    long cancelT0 = System.nanoTime();
                    cancelClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            cancelStatus.set(Byte.valueOf(status));
                            cancelMsg.set(message);
                        }
                    });
                    long cancelElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelT0);
                    cancelFuture.get(5, TimeUnit.SECONDS);
                    Assert.assertEquals("cancel during planned_upgrade must return STATUS_CANCELLED",
                            Byte.valueOf(io.questdb.client.cutlass.qwp.protocol.QwpConstants.STATUS_CANCELLED),
                            cancelStatus.get());
                    Assert.assertTrue("cancel must unwind promptly (< 1000ms), got " + cancelElapsedMs + "ms (msg=" + cancelMsg.get() + ")",
                            cancelElapsedMs < 1_000L);
                } finally {
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                    bgE.shutdownNow();
                }

                // Part F (P2-4 + T3): Coordinator quorum-unavailable fallback after cached planned_upgrade MUST NOT
                // loop in executeImpl (exits after 1 reconnect round because lastDiscoveryRefreshFresh == false);
                // also verify 30s window expiry and 0ms backoff cap!
                c5.setState(cursor(AUTH_ID, 11L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                String shortLookupPrimaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=on;"
                        + "failover_backoff_initial_ms=50;failover_backoff_max_ms=5000;failover_max_duration_ms=5000;";
                try (QwpQueryClient unavailClient = QwpQueryClient.fromConfig(shortLookupPrimaryCfg)) {
                    java.lang.reflect.Field lookupTimeoutField = QwpQueryClient.class.getDeclaredField("discoveryLookupTimeoutMs");
                    lookupTimeoutField.setAccessible(true);
                    lookupTimeoutField.setLong(unavailClient, 500L);
                    unavailClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(unavailClient, "SELECT 1"));
                    final AtomicBoolean droppedF = new AtomicBoolean(false);
                    java.lang.reflect.Field winFieldF = QwpQueryClient.class.getDeclaredField("plannedUpgradeWindowActive");
                    winFieldF.setAccessible(true);
                    java.lang.reflect.Field lockFieldF = QwpQueryClient.class.getDeclaredField("discoveryStateLock");
                    lockFieldF.setAccessible(true);
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedF.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 12L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                            while (System.nanoTime() < waitEnd) {
                                try {
                                    synchronized (lockFieldF.get(unavailClient)) {
                                        if (winFieldF.getBoolean(unavailClient)) {
                                            break;
                                        }
                                    }
                                    Thread.sleep(2L);
                                } catch (Exception ignored) {
                                    break;
                                }
                            }
                            c5.setQuorumUnavailable(true);
                            p1.disconnectAll();
                        }
                    });
                    final AtomicReference<String> unavailErr = new AtomicReference<>();
                    unavailClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            unavailErr.set(message);
                        }
                    });
                    Assert.assertNotNull("expected failover error when coordinator is unavailable", unavailErr.get());
                    Assert.assertEquals("stale cached planned_upgrade on unavailable coordinator must stop after 1 failed round",
                            1L, unavailClient.health().getFailedRounds());
                } finally {
                    c5.setQuorumUnavailable(false);
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                }

                // Part G (T3): 30s window expiry via failoverNanoClock + 0ms backoff bounded by failoverMaxAttempts!
                c5.setState(cursor(AUTH_ID, 13L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final AtomicLong fakeQueryClock = new AtomicLong(1_000_000_000L);
                String zeroBackoffPrimaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=on;failover_max_attempts=3;"
                        + "failover_backoff_initial_ms=0;failover_backoff_max_ms=0;failover_max_duration_ms=5000;";
                try (QwpQueryClient zeroBackoffClient = QwpQueryClient.fromConfig(zeroBackoffPrimaryCfg)) {
                    java.lang.reflect.Field clockField = QwpQueryClient.class.getDeclaredField("failoverNanoClock");
                    clockField.setAccessible(true);
                    clockField.set(zeroBackoffClient, (java.util.function.LongSupplier) fakeQueryClock::get);
                    zeroBackoffClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(zeroBackoffClient, "SELECT 1"));
                    final AtomicInteger zeroLookups = new AtomicInteger();
                    final AtomicBoolean droppedG = new AtomicBoolean(false);
                    c5.setOnLookupHook(() -> {
                        if (droppedG.get()) {
                            zeroLookups.incrementAndGet();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedG.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 14L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            p1.disconnectAll();
                        }
                    });
                    final AtomicReference<String> zeroErr = new AtomicReference<>();
                    long zeroT0 = System.nanoTime();
                    zeroBackoffClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            zeroErr.set(message);
                        }
                    });
                    long zeroMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - zeroT0);
                    Assert.assertNotNull("0ms backoff planned_upgrade must terminate after failoverMaxAttempts", zeroErr.get());
                    Assert.assertEquals("0ms backoff must be bounded by failoverMaxAttempts=3", 3, zeroLookups.get());
                    Assert.assertTrue("0ms backoff must not sleep 200ms (got " + zeroMs + "ms)", zeroMs < 500L);
                    // Verify 30s window expiry directly on isWithinPlannedUpgradeWindow!
                    java.lang.reflect.Method withinMethod = QwpQueryClient.class.getDeclaredMethod(
                            "isWithinPlannedUpgradeWindow", long.class);
                    withinMethod.setAccessible(true);
                    Assert.assertTrue("within 30s window at t+29s",
                            ((Boolean) withinMethod.invoke(zeroBackoffClient,
                                    Long.valueOf(fakeQueryClock.get() + TimeUnit.SECONDS.toNanos(29L)))).booleanValue());
                    Assert.assertFalse("expired after 30s window at t+30s",
                            ((Boolean) withinMethod.invoke(zeroBackoffClient,
                                    Long.valueOf(fakeQueryClock.get() + TimeUnit.SECONDS.toNanos(30L)))).booleanValue());
                } finally {
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                }

                // Part H (H-T2, H-T3, H1, H2):
                // 1. P2-2 deterministic regression: pre-install planned_upgrade in topologyRouter BEFORE
                //    refreshDiscoveryTopologyForRead so router.updateTopology returns false (DUPLICATE); verify
                //    plannedUpgradeWindowActive still becomes true!
                c5.setState(cursor(AUTH_ID, 15L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                try (QwpQueryClient p22Client = QwpQueryClient.fromConfig(primaryCfg)) {
                    p22Client.connect();
                    ManagedCursor c16 = cursor(AUTH_ID, 16L);
                    DiscoverySnapshot planned16 = DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1));
                    c5.setState(c16, planned16);
                    java.lang.reflect.Field routerField = QwpQueryClient.class.getDeclaredField("topologyRouter");
                    routerField.setAccessible(true);
                    Object router = routerField.get(p22Client);
                    java.lang.reflect.Method updateTopo = router.getClass().getDeclaredMethod(
                            "updateTopology", ManagedCursor.class, DiscoverySnapshot.class);
                    updateTopo.setAccessible(true);
                    updateTopo.invoke(router, c16, planned16);
                    // Reset plannedUpgradeWindowActive to simulate watch preempted before discoveryStateLock!
                    java.lang.reflect.Field winFieldH = QwpQueryClient.class.getDeclaredField("plannedUpgradeWindowActive");
                    winFieldH.setAccessible(true);
                    java.lang.reflect.Field activeFieldH = QwpQueryClient.class.getDeclaredField("plannedUpgradeActive");
                    activeFieldH.setAccessible(true);
                    java.lang.reflect.Field cursorFieldH = QwpQueryClient.class.getDeclaredField("plannedUpgradeCursor");
                    cursorFieldH.setAccessible(true);
                    java.lang.reflect.Field lockFieldH = QwpQueryClient.class.getDeclaredField("discoveryStateLock");
                    lockFieldH.setAccessible(true);
                    synchronized (lockFieldH.get(p22Client)) {
                        winFieldH.setBoolean(p22Client, false);
                        activeFieldH.setBoolean(p22Client, false);
                        cursorFieldH.set(p22Client, cursor(AUTH_ID, 15L));
                    }
                    java.lang.reflect.Method refreshMethod = QwpQueryClient.class.getDeclaredMethod("refreshDiscoveryTopologyForRead");
                    refreshMethod.setAccessible(true);
                    refreshMethod.invoke(p22Client);
                    synchronized (lockFieldH.get(p22Client)) {
                        Assert.assertTrue("refreshDiscoveryTopologyForRead must sync plannedUpgradeWindowActive even on DUPLICATE router update",
                                winFieldH.getBoolean(p22Client));
                    }
                }

                // 2. H-T3: Drive 30s window expiry AND failoverMaxDurationMs expiry AND InterruptedException
                //    through executeImpl's shared awaitPlannedUpgradeRetryStep!
                c5.setState(cursor(AUTH_ID, 17L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final AtomicLong clock30s = new AtomicLong(1_000_000_000L);
                String unboundedDurPrimaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=on;failover_backoff_initial_ms=50;"
                        + "failover_backoff_max_ms=5000;failover_max_duration_ms=0;";
                try (QwpQueryClient exp30Client = QwpQueryClient.fromConfig(unboundedDurPrimaryCfg)) {
                    java.lang.reflect.Field clockField = QwpQueryClient.class.getDeclaredField("failoverNanoClock");
                    clockField.setAccessible(true);
                    clockField.set(exp30Client, (java.util.function.LongSupplier) clock30s::get);
                    exp30Client.connect();
                    Assert.assertEquals(100L, executeSingleLong(exp30Client, "SELECT 1"));
                    final AtomicInteger exp30Lookups = new AtomicInteger();
                    final AtomicBoolean droppedExp30 = new AtomicBoolean(false);
                    c5.setOnLookupHook(() -> {
                        if (droppedExp30.get() && exp30Lookups.incrementAndGet() == 2) {
                            // Jump past 30s window -> executeImpl MUST stop immediately on lookup 2!
                            clock30s.addAndGet(TimeUnit.SECONDS.toNanos(31L));
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedExp30.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 18L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            p1.disconnectAll();
                        }
                    });
                    final AtomicReference<String> exp30Err = new AtomicReference<>();
                    exp30Client.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            exp30Err.set(message);
                        }
                    });
                    Assert.assertNotNull("30s window expiry must end planned_upgrade retry loop", exp30Err.get());
                    Assert.assertEquals("expected exactly 2 lookups before 30s expiry exit", 2, exp30Lookups.get());
                } finally {
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                }

                // 3. H-T3: failoverMaxDurationMs expiry (within 30s window) + InterruptedException exit + H1/H2!
                c5.setState(cursor(AUTH_ID, 19L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final AtomicLong clockDur = new AtomicLong(1_000_000_000L);
                try (QwpQueryClient durClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    java.lang.reflect.Field clockField = QwpQueryClient.class.getDeclaredField("failoverNanoClock");
                    clockField.setAccessible(true);
                    clockField.set(durClient, (java.util.function.LongSupplier) clockDur::get);
                    durClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(durClient, "SELECT 1"));
                    final AtomicInteger durLookups = new AtomicInteger();
                    final AtomicBoolean droppedDur = new AtomicBoolean(false);
                    c5.setOnLookupHook(() -> {
                        if (droppedDur.get() && durLookups.incrementAndGet() == 2) {
                            // Jump +6s (> 5s failoverMaxDurationMs, still < 30s planned_upgrade window)!
                            clockDur.addAndGet(TimeUnit.SECONDS.toNanos(6L));
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedDur.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 20L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            p1.disconnectAll();
                        }
                    });
                    final AtomicReference<String> durErr = new AtomicReference<>();
                    durClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            durErr.set(message);
                        }
                    });
                    Assert.assertNotNull("failoverMaxDurationMs expiry must end planned_upgrade retry loop", durErr.get());
                    Assert.assertEquals("expected exactly 2 lookups before failoverMaxDurationMs exit", 2, durLookups.get());
                } finally {
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                }

                // 4. H1 + H2: externalCancelCheck set before execute() on reconnectNeeded client returns
                //    STATUS_CANCELLED immediately (never enters retry loop) AND transitions health out of CONNECTED!
                c5.setState(cursor(AUTH_ID, 21L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                try (QwpQueryClient cancelHealthClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    cancelHealthClient.connect();
                    Assert.assertEquals(ConnectionHealth.State.CONNECTED, cancelHealthClient.health().getState());
                    java.lang.reflect.Field reconnectNeededF = QwpQueryClient.class.getDeclaredField("reconnectNeeded");
                    reconnectNeededF.setAccessible(true);
                    c5.setState(cursor(AUTH_ID, 22L), DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                    long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (!reconnectNeededF.getBoolean(cancelHealthClient) && System.nanoTime() < waitEnd) {
                        Thread.sleep(5L);
                    }
                    Assert.assertTrue(reconnectNeededF.getBoolean(cancelHealthClient));
                    // Simulate QueryWorker dispatch-window cancelRequested = true BEFORE executeExclusive() runs!
                    cancelHealthClient.setExternalCancelCheck(() -> true);
                    final AtomicInteger cancelLookups = new AtomicInteger();
                    c5.setOnLookupHook(cancelLookups::incrementAndGet);
                    final AtomicReference<Byte> h1Status = new AtomicReference<>();
                    cancelHealthClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            h1Status.set(Byte.valueOf(status));
                        }
                    });
                    Assert.assertEquals("H1: dispatch-window cancel must return STATUS_CANCELLED immediately",
                            Byte.valueOf(io.questdb.client.cutlass.qwp.protocol.QwpConstants.STATUS_CANCELLED),
                            h1Status.get());
                    Assert.assertEquals("H1: cancelled pre-execute reconnect must not run discovery lookups", 0, cancelLookups.get());
                    Assert.assertFalse("client must be disconnected after reconnectNeeded teardown", cancelHealthClient.isConnected());
                    Assert.assertNotEquals("H2: disconnected client health must not remain CONNECTED",
                            ConnectionHealth.State.CONNECTED, cancelHealthClient.health().getState());
                } finally {
                    c5.setOnLookupHook(null);
                }

                // 5. H-T3: Interrupt during planned_upgrade retry sleep exits cleanly and preserves interrupt status!
                c5.setState(cursor(AUTH_ID, 23L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final ExecutorService bgInt = Executors.newSingleThreadExecutor();
                try (QwpQueryClient intClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    intClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(intClient, "SELECT 1"));
                    final AtomicBoolean droppedInt = new AtomicBoolean(false);
                    final Thread execThread = Thread.currentThread();
                    final CountDownLatch firstLookupHit = new CountDownLatch(1);
                    c5.setOnLookupHook(() -> {
                        if (droppedInt.get()) {
                            firstLookupHit.countDown();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (droppedInt.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 24L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            p1.disconnectAll();
                        }
                    });
                    Future<?> interrupter = bgInt.submit(() -> {
                        try {
                            if (firstLookupHit.await(5, TimeUnit.SECONDS)) {
                                // Wait deterministically until execThread enters Thread.sleep(plannedDelay)
                                // (TIMED_WAITING) before interrupting, avoiding any fixed-sleep race against lookupFresh!
                                long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                                while (execThread.getState() != Thread.State.TIMED_WAITING
                                        && System.nanoTime() < waitDeadline) {
                                    Thread.sleep(1L);
                                }
                                execThread.interrupt();
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    final AtomicReference<String> intErr = new AtomicReference<>();
                    intClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            intErr.set(message);
                        }
                    });
                    boolean wasInterrupted = Thread.interrupted();
                    interrupter.get(5, TimeUnit.SECONDS);
                    Assert.assertTrue("interrupt status must be preserved after InterruptedException", wasInterrupted);
                    Assert.assertNotNull(intErr.get());
                    Assert.assertTrue("expected interrupted message, got: " + intErr.get(),
                            intErr.get().contains("interrupted"));
                } finally {
                    Thread.interrupted();
                    p1.setBeforeQueryReplyHook(null);
                    c5.setOnLookupHook(null);
                    bgInt.shutdownNow();
                }

                // 6. P4-T3: failover=off on pre-execute reconnectNeeded during planned_upgrade MUST fail in 1 round!
                c5.setState(cursor(AUTH_ID, 25L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                String noFailoverPrimaryCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=off;";
                try (QwpQueryClient noFailoverClient = QwpQueryClient.fromConfig(noFailoverPrimaryCfg)) {
                    noFailoverClient.connect();
                    java.lang.reflect.Field reconnectNeededOff = QwpQueryClient.class.getDeclaredField("reconnectNeeded");
                    reconnectNeededOff.setAccessible(true);
                    c5.setState(cursor(AUTH_ID, 26L), DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                    long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (!reconnectNeededOff.getBoolean(noFailoverClient) && System.nanoTime() < waitEnd) {
                        Thread.sleep(5L);
                    }
                    Assert.assertTrue(reconnectNeededOff.getBoolean(noFailoverClient));
                    final AtomicReference<String> offErr = new AtomicReference<>();
                    noFailoverClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            offErr.set(message);
                        }
                    });
                    Assert.assertNotNull("failover=off must fail immediately on planned_upgrade", offErr.get());
                    Assert.assertEquals("failover=off must not retry past 1 round", 1L, noFailoverClient.health().getFailedRounds());
                }

                // 7. P4-1 & P4-T2:
                //    (a) target=replica with HTTP 421 rejecting replica during planned_upgrade (even with
                //        failover_max_duration_ms=0!) MUST NOT spin (fails immediately in 1 round because
                //        lastConnectWalkZeroEligiblePlannedUpgrade == false)!
                //    (b) Deterministic primaryRestoredDuringAttempt: when lastConnectWalkZeroEligiblePlannedUpgrade
                //        is true and watch delivers Active P(g+1) (clearing plannedUpgradeWindowActive),
                //        awaitPlannedUpgradeRetryStep returns 1 immediately (< 50ms) and consumes the flag!
                c5.setState(cursor(AUTH_ID, 27L), DiscoverySnapshot.noActive(
                        PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                String replicaUnboundedCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=replica;failover=on;failover_max_duration_ms=0;";
                try (QwpQueryClient replicaClient = QwpQueryClient.fromConfig(replicaUnboundedCfg)) {
                    replicaClient.connect();
                    Assert.assertEquals(301L, executeSingleLong(replicaClient, "SELECT 1"));
                    final AtomicBoolean droppedR = new AtomicBoolean(false);
                    r1.setBeforeQueryReplyHook(() -> {
                        if (droppedR.compareAndSet(false, true)) {
                            r1.setRejectReadUpgrade421Role("primary_catchup");
                            r1.disconnectAll();
                        }
                    });
                    final AtomicReference<String> repErr = new AtomicReference<>();
                    replicaClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            repErr.set(message);
                        }
                    });
                    Assert.assertNotNull("target=replica with 421-rejecting replica must fail cleanly", repErr.get());
                    Assert.assertEquals("P4-1: target=replica 421 during planned_upgrade must not spin (1 round only)",
                            1L, replicaClient.health().getFailedRounds());
                } finally {
                    r1.setRejectReadUpgrade421Role(null);
                    r1.setBeforeQueryReplyHook(null);
                }

                // (b) Deterministic primaryRestoredDuringAttempt immediate 0ms retry & flag consumption:
                c5.setState(cursor(AUTH_ID, 28L), new DiscoverySnapshot(
                        PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                try (QwpQueryClient restoredRaceClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    restoredRaceClient.connect();
                    java.lang.reflect.Field zeroEligF = QwpQueryClient.class.getDeclaredField("lastConnectWalkZeroEligiblePlannedUpgrade");
                    zeroEligF.setAccessible(true);
                    zeroEligF.setBoolean(restoredRaceClient, true);
                    java.lang.reflect.Method stepM = QwpQueryClient.class.getDeclaredMethod(
                            "awaitPlannedUpgradeRetryStep",
                            boolean.class, int.class, boolean.class, long.class, long.class,
                            java.util.function.LongSupplier.class, QwpColumnBatchHandler.class,
                            long.class, byte.class, String.class);
                    stepM.setAccessible(true);
                    long t0 = System.nanoTime();
                    int firstAction = ((Integer) stepM.invoke(
                            restoredRaceClient,
                            Boolean.FALSE, Integer.valueOf(1), Boolean.FALSE, Long.valueOf(0L), Long.valueOf(0L),
                            null, null, Long.valueOf(-1L), Byte.valueOf((byte) 0), "interrupted"
                    )).intValue();
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    Assert.assertEquals("primaryRestoredDuringAttempt must return 1 to retry immediately", 1, firstAction);
                    Assert.assertTrue("primaryRestoredDuringAttempt must not sleep 200ms (got " + elapsedMs + "ms)", elapsedMs < 80L);
                    Assert.assertFalse("primaryRestoredDuringAttempt must consume flag after one immediate retry",
                            zeroEligF.getBoolean(restoredRaceClient));
                    int secondAction = ((Integer) stepM.invoke(
                            restoredRaceClient,
                            Boolean.FALSE, Integer.valueOf(2), Boolean.FALSE, Long.valueOf(0L), Long.valueOf(0L),
                            null, null, Long.valueOf(-1L), Byte.valueOf((byte) 0), "interrupted"
                    )).intValue();
                    Assert.assertEquals("second call after flag consumed must stop retrying (return 0)", 0, secondAction);
                }

                // 8. Pass 5 (P5-1): Mid-walk HTTP 421 role rejection on target=primary while transitioning to
                //    fresh NoActive(planned_upgrade) MUST set lastConnectWalkZeroEligiblePlannedUpgrade=true
                //    so executeImpl enters the planned_upgrade retry loop and succeeds when P2 becomes active!
                c5.setState(cursor(AUTH_ID, 29L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final Thread[] switcherRef = new Thread[1];
                try (QwpQueryClient midWalk421Client = QwpQueryClient.fromConfig(primaryCfg)) {
                    midWalk421Client.connect();
                    Assert.assertEquals(100L, executeSingleLong(midWalk421Client, "SELECT 1"));
                    // Trigger mid-stream disconnect on P1 while c5 is STILL Active(P1).
                    // Initial reconnect lookup deterministically observes Active(P1), dials P1, hits HTTP 421;
                    // P1's onReject421Hook synchronously flips c5 to NoActive(planned_upgrade) BEFORE returning 421,
                    // so the client's mid-walk refresh deterministically sees fresh planned_upgrade (0 eligible),
                    // enters awaitPlannedUpgradeRetryStep, and succeeds 350ms later when P2 becomes Active!
                    final AtomicBoolean saw421Hook = new AtomicBoolean(false);
                    final AtomicBoolean triggeredMidWalk = new AtomicBoolean(false);
                    p1.setOnReject421Hook(() -> {
                        if (saw421Hook.compareAndSet(false, true)) {
                            c5.setState(cursor(AUTH_ID, 30L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            Thread switcher = new Thread(() -> {
                                try {
                                    Thread.sleep(350L);
                                    c5.setState(cursor(AUTH_ID, 31L), new DiscoverySnapshot(
                                            PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                                } catch (InterruptedException ignored) {
                                    Thread.currentThread().interrupt();
                                }
                            }, "test-midwalk-421-switcher");
                            switcher.setDaemon(true);
                            switcherRef[0] = switcher;
                            switcher.start();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (triggeredMidWalk.compareAndSet(false, true)) {
                            p1.setRejectReadUpgrade421Role("primary_catchup");
                            p1.disconnectAll();
                        }
                    });
                    long val = executeSingleLong(midWalk421Client, "SELECT 1");
                    Assert.assertEquals("mid-walk 421 -> planned_upgrade -> Active(P2) must succeed on P2", 200L, val);
                    Assert.assertTrue("P1 must have deterministically served HTTP 421 before planned_upgrade refresh",
                            saw421Hook.get());
                } finally {
                    p1.setOnReject421Hook(null);
                    p1.setRejectReadUpgrade421Role(null);
                    p1.setBeforeQueryReplyHook(null);
                    if (switcherRef[0] != null) {
                        switcherRef[0].join(5_000L);
                    }
                }

                // 9. Pass 6 & Pass 7: Mid-walk TCP close/reject (HttpClientException on P(g) exit(75)) on
                //    target=primary right as coordinator transitions Active(P1) -> NoActive(planned_upgrade)
                //    (with watch NOT broadcasting cursor 33 so only post-exhaustion refresh can observe it!)
                //    MUST perform post-exhaustion discovery refresh, enter awaitPlannedUpgradeRetryStep, and
                //    succeed on P2; and (b) if coordinator already jumped straight to Active(P2) before the
                //    post-exhaustion refresh, MUST immediately retry P2 within the same walk!
                c5.setState(cursor(AUTH_ID, 32L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                final Thread[] switcherRef2 = new Thread[1];
                try (QwpQueryClient tcpDropClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    tcpDropClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(tcpDropClient, "SELECT 1"));
                    int lookupsBeforeTcpDrop = c5.lookupCount();
                    final AtomicBoolean sawTcpDropHook = new AtomicBoolean(false);
                    final AtomicBoolean triggeredTcpDrop = new AtomicBoolean(false);
                    p1.setOnRejectConnectionHook(() -> {
                        if (sawTcpDropHook.compareAndSet(false, true)) {
                            // Do NOT broadcast cursor 33 over watch so preRefresh stays Active(P1) and
                            // only connectWalkDiscovery's post-exhaustion refreshDiscoveryTopologyForRead() can observe it!
                            c5.setStateWithoutWatchBroadcast(cursor(AUTH_ID, 33L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            Thread switcher = new Thread(() -> {
                                try {
                                    Thread.sleep(350L);
                                    c5.setState(cursor(AUTH_ID, 34L), new DiscoverySnapshot(
                                            PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                                } catch (InterruptedException ignored) {
                                    Thread.currentThread().interrupt();
                                }
                            }, "test-midwalk-tcpdrop-switcher");
                            switcher.setDaemon(true);
                            switcherRef2[0] = switcher;
                            switcher.start();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (triggeredTcpDrop.compareAndSet(false, true)) {
                            p1.setRejectConnections(true);
                        }
                    });
                    long val = executeSingleLong(tcpDropClient, "SELECT 1");
                    Assert.assertEquals("P(g) exit(75) TCP drop -> planned_upgrade -> Active(P2) must succeed on P2", 200L, val);
                    Assert.assertTrue("P1 must have deterministically dropped reconnect socket before planned_upgrade refresh",
                            sawTcpDropHook.get());
                    Assert.assertTrue("post-exhaustion refresh must have issued fresh lookup beyond initial lookup (delta="
                            + (c5.lookupCount() - lookupsBeforeTcpDrop) + ")",
                            c5.lookupCount() >= lookupsBeforeTcpDrop + 2);
                } finally {
                    p1.setOnRejectConnectionHook(null);
                    p1.setRejectConnections(false);
                    p1.setBeforeQueryReplyHook(null);
                    if (switcherRef2[0] != null) {
                        switcherRef2[0].join(5_000L);
                    }
                }

                // 9(b): P(g) exit(75) TCP drop where coordinator already reached Active(P2) (watch suppressed) ->
                // post-exhaustion refresh discovers newer cursor with Active(P2) and succeeds in the SAME walk!
                c5.setState(cursor(AUTH_ID, 35L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                try (QwpQueryClient tcpDropFastRestoreClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    tcpDropFastRestoreClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(tcpDropFastRestoreClient, "SELECT 1"));
                    final AtomicBoolean sawFastRestoreHook = new AtomicBoolean(false);
                    final AtomicBoolean triggeredFastRestore = new AtomicBoolean(false);
                    p1.setOnRejectConnectionHook(() -> {
                        if (sawFastRestoreHook.compareAndSet(false, true)) {
                            c5.setStateWithoutWatchBroadcast(cursor(AUTH_ID, 36L), new DiscoverySnapshot(
                                    PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (triggeredFastRestore.compareAndSet(false, true)) {
                            p1.setRejectConnections(true);
                        }
                    });
                    long val = executeSingleLong(tcpDropFastRestoreClient, "SELECT 1");
                    Assert.assertEquals("P(g) exit(75) TCP drop -> immediate Active(P2) on post-exhaustion refresh must succeed", 200L, val);
                    Assert.assertTrue("P1 reject hook must have fired", sawFastRestoreHook.get());
                    Assert.assertEquals("must succeed within the single reconnect round (0 failed rounds)",
                            0L, tcpDropFastRestoreClient.health().getFailedRounds());
                } finally {
                    p1.setOnRejectConnectionHook(null);
                    p1.setRejectConnections(false);
                    p1.setBeforeQueryReplyHook(null);
                }

                // 9(c): Pass 9 — (i) An unrelated replica watch update advancing cursor (37 -> 38) during P1's
                //       TCP drop MUST NOT suppress the post-exhaustion discovery refresh for watchless cursor 39
                //       (planned_upgrade); (ii) target=replica with ZERO eligible replicas during planned_upgrade
                //       MUST fail fast in 1 round (never waiting 30s for a primary upgrade).
                DiscoveryServer sR1NotReady = replica(NODE_R1, 1L, 1L, r1.getPort(), "r1.internal", "eu-west-1a", false);
                c5.setState(cursor(AUTH_ID, 37L), new DiscoverySnapshot(
                        PrimaryProjection.active(b1), Arrays.asList(sP1, sR1NotReady)));
                final Thread[] switcherRef3 = new Thread[1];
                try (QwpQueryClient unrelatedWatchClient = QwpQueryClient.fromConfig(primaryCfg)) {
                    unrelatedWatchClient.connect();
                    Assert.assertEquals(100L, executeSingleLong(unrelatedWatchClient, "SELECT 1"));
                    java.lang.reflect.Field routerFieldUnrel = QwpQueryClient.class.getDeclaredField("topologyRouter");
                    routerFieldUnrel.setAccessible(true);
                    final io.questdb.client.cutlass.qwp.client.TopologyEndpointRouter unrelRouter =
                            (io.questdb.client.cutlass.qwp.client.TopologyEndpointRouter) routerFieldUnrel.get(unrelatedWatchClient);
                    long watchAttachEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (c5.activeWatchCount() < 1 && System.nanoTime() < watchAttachEnd) {
                        Thread.sleep(10L);
                    }
                    Assert.assertTrue("unrelatedWatchClient watch must attach before cursor 38 test", c5.activeWatchCount() >= 1);
                    int lookupsBeforeUnrelated = c5.lookupCount();
                    final AtomicBoolean sawUnrelatedHook = new AtomicBoolean(false);
                    final AtomicBoolean sawCursor38OnWatch = new AtomicBoolean(false);
                    final AtomicBoolean triggeredUnrelated = new AtomicBoolean(false);
                    p1.setOnRejectConnectionHook(() -> {
                        if (sawUnrelatedHook.compareAndSet(false, true)) {
                            // Broadcast an unrelated replica readiness update (cursor 38, same P1) over watch
                            // and wait until unrelatedWatchClient's topologyRouter commits cursor 38 BEFORE
                            // closing the rejected socket, then advance coordinator to watchless cursor 39!
                            c5.setState(cursor(AUTH_ID, 38L), new DiscoverySnapshot(
                                    PrimaryProjection.active(b1), Arrays.asList(sP1, sR1)));
                            long waitC38End = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (System.nanoTime() < waitC38End) {
                                ManagedCursor cur = unrelRouter.currentCursor();
                                if (cur != null && cur.index() >= 38L) {
                                    sawCursor38OnWatch.set(true);
                                    break;
                                }
                                try {
                                    Thread.sleep(5L);
                                } catch (InterruptedException ie) {
                                    Thread.currentThread().interrupt();
                                    break;
                                }
                            }
                            c5.setStateWithoutWatchBroadcast(cursor(AUTH_ID, 39L), DiscoverySnapshot.noActive(
                                    PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1)));
                            Thread switcher = new Thread(() -> {
                                try {
                                    Thread.sleep(350L);
                                    c5.setState(cursor(AUTH_ID, 40L), new DiscoverySnapshot(
                                            PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                                } catch (InterruptedException ignored) {
                                    Thread.currentThread().interrupt();
                                }
                            }, "test-unrelated-watch-switcher");
                            switcher.setDaemon(true);
                            switcherRef3[0] = switcher;
                            switcher.start();
                        }
                    });
                    p1.setBeforeQueryReplyHook(() -> {
                        if (triggeredUnrelated.compareAndSet(false, true)) {
                            p1.setRejectConnections(true);
                        }
                    });
                    long val = executeSingleLong(unrelatedWatchClient, "SELECT 1");
                    Assert.assertEquals("unrelated replica watch commit must not skip post-exhaustion planned_upgrade refresh",
                            200L, val);
                    Assert.assertTrue("P1 reject hook must have fired", sawUnrelatedHook.get());
                    Assert.assertTrue("watch must have committed cursor 38 before socket close", sawCursor38OnWatch.get());
                    Assert.assertTrue("post-exhaustion refresh must have queried coordinator after cursor 38",
                            c5.lookupCount() >= lookupsBeforeUnrelated + 2);
                } finally {
                    p1.setOnRejectConnectionHook(null);
                    p1.setRejectConnections(false);
                    p1.setBeforeQueryReplyHook(null);
                    if (switcherRef3[0] != null) {
                        switcherRef3[0].join(5_000L);
                    }
                }

                // (ii) target=replica with zero eligible replicas during NoActive(planned_upgrade) fails fast (1 round):
                c5.setState(cursor(AUTH_ID, 41L), new DiscoverySnapshot(
                        PrimaryProjection.active(b2), Arrays.asList(sP2, sR1)));
                try (QwpQueryClient zeroReplicaClient = QwpQueryClient.fromConfig(replicaUnboundedCfg)) {
                    zeroReplicaClient.connect();
                    Assert.assertEquals(301L, executeSingleLong(zeroReplicaClient, "SELECT 1"));
                    c5.setState(cursor(AUTH_ID, 42L), DiscoverySnapshot.noActive(
                            PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.emptyList()));
                    java.lang.reflect.Field reconnectNeededZeroRep = QwpQueryClient.class.getDeclaredField("reconnectNeeded");
                    reconnectNeededZeroRep.setAccessible(true);
                    long zeroWaitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!reconnectNeededZeroRep.getBoolean(zeroReplicaClient) && System.nanoTime() < zeroWaitEnd) {
                        Thread.sleep(10L);
                    }
                    Assert.assertTrue("watch must mark reconnectNeeded on zero-replica transition",
                            reconnectNeededZeroRep.getBoolean(zeroReplicaClient));
                    long t0 = System.nanoTime();
                    final AtomicReference<String> zeroRepErr = new AtomicReference<>();
                    zeroReplicaClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            zeroRepErr.set(message);
                        }
                    });
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    Assert.assertNotNull("target=replica with 0 eligible replicas must fail cleanly", zeroRepErr.get());
                    Assert.assertTrue("target=replica with 0 replicas must fail fast without 200ms planned_upgrade retry loop (got "
                            + elapsedMs + "ms)", elapsedMs < 2_000L);
                    Assert.assertEquals("target=replica with 0 replicas must not retry past 1 round",
                            1L, zeroReplicaClient.health().getFailedRounds());
                }

                // (iii) Pass 10: STALE_IGNORED historical-prefix planned_upgrade lookup against a router already
                //       at Active(P2) MUST NOT return true from refreshDiscoveryTopologyForRead() or spin!
                final DiscoverySnapshot plannedSnap43 = DiscoverySnapshot.noActive(
                        PrimaryProjection.REASON_PLANNED_UPGRADE, Collections.singletonList(sR1));
                final DiscoverySnapshot activeSnap44 = new DiscoverySnapshot(
                        PrimaryProjection.active(b2), Arrays.asList(sP2, sR1));
                final ManagedCursor c43 = cursor(AUTH_ID, 43L);
                final ManagedCursor c44 = cursor(AUTH_ID, 44L);
                final AtomicInteger staleLookupCalls = new AtomicInteger();
                ManagedDiscoveryClient staleReturningDiscovery = new ManagedDiscoveryClient() {
                    @Override
                    public LookupResult lookupFresh(long timeoutMillis) {
                        int n = staleLookupCalls.incrementAndGet();
                        // First lookup installs Active(P2) at cursor 44; subsequent lookups return stale
                        // historical-prefix cursor 43 (NoActive planned_upgrade) -> STALE_IGNORED!
                        return n == 1 ? LookupResult.ok(activeSnap44, c44) : LookupResult.ok(plannedSnap43, c43);
                    }

                    @Override
                    public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
                        return () -> {
                        };
                    }

                    @Override
                    public void close() {
                    }
                };
                String primaryUnboundedCfg = "wss::discovery=127.0.0.1:" + c5.getPort()
                        + ";discovery_tls_roots=" + caPath
                        + ";zone=eu-west-1a;target=primary;failover=on;failover_max_duration_ms=0;";
                try (QwpQueryClient staleClient = QwpQueryClient.fromConfig(primaryUnboundedCfg)) {
                    staleClient.useSharedManagedDiscovery(staleReturningDiscovery);
                    staleClient.connect();
                    Assert.assertEquals(200L, executeSingleLong(staleClient, "SELECT 1"));
                    final AtomicBoolean droppedP2 = new AtomicBoolean(false);
                    p2.setBeforeQueryReplyHook(() -> {
                        if (droppedP2.compareAndSet(false, true)) {
                            p2.setRejectConnections(true);
                        }
                    });
                    final AtomicReference<String> staleErr = new AtomicReference<>();
                    staleClient.execute("SELECT 1", new QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                        }

                        @Override
                        public void onError(byte status, String message) {
                            staleErr.set(message);
                        }
                    });
                    Assert.assertNotNull("unreachable P2 with STALE_IGNORED planned_upgrade lookup must fail cleanly", staleErr.get());
                    Assert.assertEquals("STALE_IGNORED planned_upgrade lookup must not spin (1 failed round only)",
                            1L, staleClient.health().getFailedRounds());
                } finally {
                    p2.setRejectConnections(false);
                    p2.setBeforeQueryReplyHook(null);
                }
            }
        });
    }

    private interface Check {
        boolean ok();
    }
}
