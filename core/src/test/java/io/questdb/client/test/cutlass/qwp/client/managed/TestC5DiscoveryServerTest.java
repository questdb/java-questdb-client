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
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Concurrency and framing tests for {@link TestC5DiscoveryServer} (#188, #189, #190).
 */
public class TestC5DiscoveryServerTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String NODE_R1 = "20000000-0000-4000-8000-000000000001";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testSendServerFrameEncodesAllRfc6455LengthTiers() throws Exception {
        int[] lengths = new int[]{0, 125, 126, 65535, 65536, 65537};
        for (int len : lengths) {
            byte[] payload = new byte[len];
            for (int i = 0; i < len; i++) {
                payload[i] = (byte) ((i * 31 + 7) & 0xFF);
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream(len + 16);
            int opcode = len <= 125 ? 0x9 : 0x2;
            TestC5DiscoveryServer.sendServerFrame(out, opcode, payload);
            byte[] wire = out.toByteArray();

            int expectedHeaderLen;
            if (len <= 125) {
                expectedHeaderLen = 2;
                Assert.assertEquals((byte) (0x80 | opcode), wire[0]);
                Assert.assertEquals((byte) len, wire[1]);
            } else if (len <= 65535) {
                expectedHeaderLen = 4;
                Assert.assertEquals((byte) (0x80 | opcode), wire[0]);
                Assert.assertEquals((byte) 126, wire[1]);
                Assert.assertEquals((byte) ((len >>> 8) & 0xFF), wire[2]);
                Assert.assertEquals((byte) (len & 0xFF), wire[3]);
            } else {
                expectedHeaderLen = 10;
                Assert.assertEquals((byte) (0x80 | opcode), wire[0]);
                Assert.assertEquals((byte) 127, wire[1]);
                long decodedLen = 0L;
                for (int i = 0; i < 8; i++) {
                    decodedLen = (decodedLen << 8) | (wire[2 + i] & 0xFFL);
                }
                Assert.assertEquals((long) len, decodedLen);
            }
            Assert.assertEquals(expectedHeaderLen + len, wire.length);
            for (int i = 0; i < len; i++) {
                Assert.assertEquals("payload mismatch at len=" + len + ", index=" + i,
                        payload[i], wire[expectedHeaderLen + i]);
            }
        }
    }

    @Test
    public void testStalledWatchSendDoesNotBlockOtherSessionsOrServers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-stalled-send").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-stalled-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            try (TestC5DiscoveryServer serverA = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                 TestC5DiscoveryServer serverB = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                serverA.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                serverB.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));

                SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
                SSLSocket stalledClient = (SSLSocket) clientSsl.getSocketFactory().createSocket();
                AtomicBoolean stopWriting = new AtomicBoolean(false);
                AtomicBoolean writerDone = new AtomicBoolean(false);
                AtomicLong writesCompleted = new AtomicLong(0);
                Thread writerThread = null;
                try {
                    stalledClient.setReceiveBufferSize(4096);
                    stalledClient.connect(new InetSocketAddress("127.0.0.1", serverA.getPort()), 5_000);
                    stalledClient.setEnabledProtocols(new String[]{"TLSv1.3"});
                    stalledClient.setSoTimeout(5_000);
                    stalledClient.startHandshake();

                    performWatchUpgradeAndSubscribe(stalledClient);
                    awaitTrue(() -> serverA.activeWatchCount() == 1, 5_000L);

                    // Intentionally stop reading from stalledClient so serverA's TCP send buffer fills
                    // and blocks inside sendServerFrame(). Send valid RFC 6455 binary data frames
                    // (opcode 0x2) to fill the send buffer rapidly without violating RFC 6455 §5.5.
                    final byte[] dataChunk = new byte[65536];
                    writerThread = new Thread(() -> {
                        try {
                            while (!stopWriting.get()) {
                                serverA.sendRawFrameToAllWatches(0x2, dataChunk);
                                writesCompleted.incrementAndGet();
                            }
                        } finally {
                            writerDone.set(true);
                        }
                    }, "test-c5-stalled-writer");
                    writerThread.setDaemon(true);
                    writerThread.start();

                    final Thread wt = writerThread;
                    awaitTrue(() -> !writerDone.get() && isBlockedInSendServerFrame(wt, writesCompleted), 10_000L);

                    // While serverA's writer is stalled inside sendServerFrame(), both an independent
                    // server instance (serverB) and a separate lookup connection on serverA must
                    // complete promptly with no JVM-global monitor contention.
                    String cfgA = "wss::discovery=127.0.0.1:" + serverA.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    String cfgB = "wss::discovery=127.0.0.1:" + serverB.getPort() + ";discovery_tls_roots=" + caPath + ";";

                    try (CoordinatorDiscoveryClient clientA = ManagedDiscoveryClient.fromConfig(cfgA);
                         CoordinatorDiscoveryClient clientB = ManagedDiscoveryClient.fromConfig(cfgB)) {
                        LookupResult resB = clientB.lookupFresh(5_000L);
                        Assert.assertTrue("lookup on serverB must succeed while serverA watch write is stalled", resB.isOk());
                        Assert.assertEquals(1L, resB.cursor().index());

                        LookupResult resA = clientA.lookupFresh(5_000L);
                        Assert.assertTrue("lookup on serverA must succeed while serverA watch write is stalled", resA.isOk());
                        Assert.assertEquals(1L, resA.cursor().index());

                        BlockingQueue<Long> serverBCursors = new LinkedBlockingQueue<>();
                        List<String> serverBResnapshots = new CopyOnWriteArrayList<>();
                        ManagedDiscoveryClient.WatchHandle watchB = clientB.watch(null, new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                                serverBCursors.add(Long.valueOf(cursor.index()));
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                                serverBResnapshots.add(reason);
                            }
                        });
                        try {
                            Assert.assertEquals(Long.valueOf(1L), serverBCursors.poll(5, TimeUnit.SECONDS));
                            awaitTrue(() -> serverB.activeWatchCount() == 1, 5_000L);
                            serverB.setState(cursor(2L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            Assert.assertEquals(Long.valueOf(2L), serverBCursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertTrue("serverB watch must see no resnapshot: " + serverBResnapshots,
                                    serverBResnapshots.isEmpty());
                        } finally {
                            watchB.close();
                        }
                    }

                    Assert.assertFalse("serverA writer must still be stalled inside sendServerFrame()",
                            writerDone.get());
                    Assert.assertTrue("serverA writer stack must still be inside sendServerFrame()",
                            hasStackFrame(writerThread, "sendServerFrame"));
                } finally {
                    stopWriting.set(true);
                    try {
                        stalledClient.close();
                    } catch (IOException ignored) {
                    }
                    if (writerThread != null) {
                        writerThread.join(5_000L);
                        Assert.assertFalse("stalled writer thread must exit after client socket close",
                                writerThread.isAlive());
                    }
                }
            }
        });
    }

    @Test
    public void testWatchAttachLinearizesWithConcurrentSetState() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-watch-setstate-lin").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-lin-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            ExecutorService executor = Executors.newFixedThreadPool(3);
            try {
                // Case 1: setState(cursor 2) runs while handleWatch() is paused right after
                // activeWatches.add(session) and before reading discoveryState. Because both
                // operations share stateLock, setState(2) must block before mutating discoveryState
                // (leaving lookup at cursor 1), and once released the watch must observe
                // snapshot(1) -> event(1 -> 2) -> event(2 -> 3) with zero resnapshots.
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    CountDownLatch inRegisterHook = new CountDownLatch(1);
                    CountDownLatch releaseRegisterHook = new CountDownLatch(1);
                    AtomicBoolean registerHookReleased = new AtomicBoolean(false);
                    c5.setAfterWatchRegisterHook(session -> {
                        Assert.assertFalse(session.isActive());
                        inRegisterHook.countDown();
                        try {
                            registerHookReleased.set(releaseRegisterHook.await(15, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });

                    String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                        BlockingQueue<Long> cursors = new LinkedBlockingQueue<>();
                        List<String> resnapshots = new CopyOnWriteArrayList<>();
                        ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                                cursors.add(Long.valueOf(cursor.index()));
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                                resnapshots.add(reason);
                            }
                        });
                        try {
                            Assert.assertTrue("handleWatch must enter afterWatchRegisterHook",
                                    inRegisterHook.await(5, TimeUnit.SECONDS));

                            AtomicReference<Thread> setState2Thread = new AtomicReference<>();
                            Future<?> setState2 = executor.submit(() -> {
                                setState2Thread.set(Thread.currentThread());
                                c5.setState(cursor(2L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            });
                            awaitTrue(() -> {
                                Thread t = setState2Thread.get();
                                return setState2.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                            }, 5_000L);
                            Assert.assertFalse("setState(2) must wait for stateLock held across register + snapshot read",
                                    setState2.isDone());
                            LookupResult preRelease = client.lookupFresh(5_000L);
                            Assert.assertTrue(preRelease.isOk());
                            Assert.assertEquals("setState(2) must not mutate discoveryState between activeWatches.add and snapshot read",
                                    1L, preRelease.cursor().index());

                            releaseRegisterHook.countDown();
                            setState2.get(5, TimeUnit.SECONDS);

                            Assert.assertEquals("watch must observe snapshot(1)",
                                    Long.valueOf(1L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertEquals("watch must observe continuous event(1 -> 2)",
                                    Long.valueOf(2L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertTrue("afterWatchRegisterHook must be released cleanly",
                                    registerHookReleased.get());

                            awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                            c5.setState(cursor(3L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            Assert.assertEquals("watch must observe event(2 -> 3) cleanly",
                                    Long.valueOf(3L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertTrue("must not trigger resnapshot/continuity break: " + resnapshots,
                                    resnapshots.isEmpty());
                        } finally {
                            releaseRegisterHook.countDown();
                            c5.setAfterWatchRegisterHook(null);
                            handle.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                }

                // Case 2: Two concurrent setState calls (2 then 3) arrive while handleWatch() is
                // holding the session monitor after sending snapshot(1). eventBroadcastLock must
                // block setState(3) before it mutates discoveryState and preserve exact wire order
                // snapshot(1) -> event(1 -> 2) -> event(2 -> 3).
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    CountDownLatch inAfterHook = new CountDownLatch(1);
                    CountDownLatch releaseAfterHook = new CountDownLatch(1);
                    c5.setAfterWatchSnapshotSendHook(session -> {
                        inAfterHook.countDown();
                        try {
                            releaseAfterHook.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });

                    String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                        BlockingQueue<Long> cursors = new LinkedBlockingQueue<>();
                        List<String> resnapshots = new CopyOnWriteArrayList<>();
                        ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                                cursors.add(Long.valueOf(cursor.index()));
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                                resnapshots.add(reason);
                            }
                        });
                        try {
                            Assert.assertEquals(Long.valueOf(1L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertTrue(inAfterHook.await(5, TimeUnit.SECONDS));

                            AtomicReference<Thread> t2Ref = new AtomicReference<>();
                            Future<?> f2 = executor.submit(() -> {
                                t2Ref.set(Thread.currentThread());
                                c5.setState(cursor(2L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            });
                            awaitTrue(() -> {
                                Thread t = t2Ref.get();
                                return f2.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                            }, 5_000L);
                            Assert.assertFalse("setState(2) must wait for handleWatch to release session monitor",
                                    f2.isDone());

                            AtomicReference<Thread> t3Ref = new AtomicReference<>();
                            Future<?> f3 = executor.submit(() -> {
                                t3Ref.set(Thread.currentThread());
                                c5.setState(cursor(3L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            });
                            awaitTrue(() -> {
                                Thread t = t3Ref.get();
                                return f3.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                            }, 5_000L);
                            Assert.assertFalse("setState(3) must wait behind setState(2) on eventBroadcastLock",
                                    f3.isDone());
                            LookupResult preRelease = client.lookupFresh(5_000L);
                            Assert.assertTrue(preRelease.isOk());
                            Assert.assertEquals("setState(3) must wait on eventBroadcastLock before mutating discoveryState",
                                    2L, preRelease.cursor().index());

                            releaseAfterHook.countDown();
                            f2.get(5, TimeUnit.SECONDS);
                            f3.get(5, TimeUnit.SECONDS);

                            Assert.assertEquals(Long.valueOf(2L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertEquals(Long.valueOf(3L), cursors.poll(5, TimeUnit.SECONDS));
                            Assert.assertTrue("ordered event delivery must not trigger resnapshot: " + resnapshots,
                                    resnapshots.isEmpty());
                        } finally {
                            releaseAfterHook.countDown();
                            c5.setAfterWatchSnapshotSendHook(null);
                            handle.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                }

                // Case 3: Concurrent watch attaches while a background writer continuously advances state.
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";

                    final int watchCount = 6;
                    List<CoordinatorDiscoveryClient> clients = new ArrayList<>(watchCount);
                    List<ManagedDiscoveryClient.WatchHandle> handles = new ArrayList<>(watchCount);
                    List<AtomicLong> latestCursors = new ArrayList<>(watchCount);
                    List<String> allResnapshots = new CopyOnWriteArrayList<>();

                    AtomicBoolean stopWriter = new AtomicBoolean(false);
                    AtomicLong lastPublished = new AtomicLong(1L);
                    Future<?> writer = executor.submit(() -> {
                        long idx = 1L;
                        while (!stopWriter.get()) {
                            idx++;
                            c5.setState(cursor(idx), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                            lastPublished.set(idx);
                            Thread.yield();
                        }
                    });
                    try {
                        for (int i = 0; i < watchCount; i++) {
                            CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg);
                            clients.add(client);
                            final AtomicLong latest = new AtomicLong(0L);
                            latestCursors.add(latest);
                            handles.add(client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                                @Override
                                public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                                    latest.set(cursor.index());
                                }

                                @Override
                                public void onResnapshotRequired(String reason) {
                                    allResnapshots.add(reason);
                                }
                            }));
                        }
                        awaitTrue(() -> c5.activeWatchCount() == watchCount && lastPublished.get() >= 20L, 10_000L);
                        stopWriter.set(true);
                        writer.get(10, TimeUnit.SECONDS);

                        final long finalIndex = lastPublished.get();
                        for (int i = 0; i < watchCount; i++) {
                            final AtomicLong latest = latestCursors.get(i);
                            awaitTrue(() -> latest.get() == finalIndex, 5_000L);
                        }
                        Assert.assertTrue("concurrent attach + rapid setState must never break continuity: " + allResnapshots,
                                allResnapshots.isEmpty());
                    } finally {
                        stopWriter.set(true);
                        for (ManagedDiscoveryClient.WatchHandle h : handles) {
                            h.close();
                        }
                        for (CoordinatorDiscoveryClient client : clients) {
                            client.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                }
            } finally {
                executor.shutdownNow();
                Assert.assertTrue("test executor must terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testWatchHooksGuardMultiWatchDeadlockAndUnblockClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-watch-hook-guards").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-hook-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                // Case 1: Two concurrent watches paused in afterWatchSnapshotSendHook can safely
                // inspect their own WatchSessionProbe without AB-BA deadlock, while an external
                // activeWatchCount() waits for both and observes 2.
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    CountDownLatch bothInHook = new CountDownLatch(2);
                    CountDownLatch releaseHook = new CountDownLatch(1);
                    List<Boolean> probeStates = new CopyOnWriteArrayList<>();
                    List<TestC5DiscoveryServer.WatchSessionProbe> probes = new CopyOnWriteArrayList<>();

                    c5.setAfterWatchSnapshotSendHook(session -> {
                        probeStates.add(Boolean.valueOf(session.isActive() || session.wasEstablished()));
                        probes.add(session);
                        bothInHook.countDown();
                        try {
                            releaseHook.await(15, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });

                    String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    try (CoordinatorDiscoveryClient c1 = ManagedDiscoveryClient.fromConfig(cfg);
                         CoordinatorDiscoveryClient c2 = ManagedDiscoveryClient.fromConfig(cfg)) {
                        CountDownLatch bothSnapshots = new CountDownLatch(2);
                        ManagedDiscoveryClient.WatchListener l = new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                                bothSnapshots.countDown();
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                            }
                        };
                        ManagedDiscoveryClient.WatchHandle h1 = c1.watch(null, l);
                        ManagedDiscoveryClient.WatchHandle h2 = c2.watch(null, l);
                        try {
                            Assert.assertTrue(bothSnapshots.await(5, TimeUnit.SECONDS));
                            Assert.assertTrue("both watches must enter hook concurrently without deadlock",
                                    bothInHook.await(5, TimeUnit.SECONDS));
                            Assert.assertEquals(2, probeStates.size());
                            Assert.assertFalse(probeStates.get(0).booleanValue());
                            Assert.assertFalse(probeStates.get(1).booleanValue());

                            AtomicReference<Thread> countThread = new AtomicReference<>();
                            Future<Integer> countFuture = executor.submit(() -> {
                                countThread.set(Thread.currentThread());
                                return Integer.valueOf(c5.activeWatchCount());
                            });
                            awaitTrue(() -> {
                                Thread t = countThread.get();
                                return countFuture.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                            }, 5_000L);
                            Assert.assertFalse(countFuture.isDone());

                            releaseHook.countDown();
                            Assert.assertEquals(2, countFuture.get(5, TimeUnit.SECONDS).intValue());
                            for (TestC5DiscoveryServer.WatchSessionProbe p : probes) {
                                Assert.assertTrue("established session must report isActive=true", p.isActive());
                                Assert.assertTrue("established session must report wasEstablished=true", p.wasEstablished());
                            }
                        } finally {
                            releaseHook.countDown();
                            c5.setAfterWatchSnapshotSendHook(null);
                            h1.close();
                            h2.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                    for (TestC5DiscoveryServer.WatchSessionProbe p : probes) {
                        Assert.assertFalse("closed session must report isActive=false", p.isActive());
                        Assert.assertTrue("closed session must retain wasEstablished=true", p.wasEstablished());
                    }
                }

                // Case 2: Calling any server-wide watch-iterating or lock-acquiring method from
                // inside a watch hook fails fast with IllegalStateException instead of deadlocking.
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                    DiscoverySnapshot snap1 = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));
                    c5.setState(cursor(1L), snap1);
                    CountDownLatch checked = new CountDownLatch(1);
                    List<String> failures = new CopyOnWriteArrayList<>();

                    c5.setAfterWatchSnapshotSendHook(session -> {
                        assertThrowsIse(failures, "activeWatchCount", c5::activeWatchCount);
                        assertThrowsIse(failures, "setState", () -> c5.setState(cursor(2L), snap1));
                        assertThrowsIse(failures, "setQuorumUnavailable", () -> c5.setQuorumUnavailable(true));
                        assertThrowsIse(failures, "revokeIdentity", () -> c5.revokeIdentity("client.internal"));
                        assertThrowsIse(failures, "sendPingToAllWatches", () -> c5.sendPingToAllWatches(new byte[]{1}));
                        assertThrowsIse(failures, "sendRawFrameToAllWatches", () -> c5.sendRawFrameToAllWatches(0x2, new byte[]{1}));
                        assertThrowsIse(failures, "sendResnapshotToAllWatches", () -> c5.sendResnapshotToAllWatches("test"));
                        assertThrowsIse(failures, "close", c5::close);
                        checked.countDown();
                    });

                    String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                        ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                            @Override
                            public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            }

                            @Override
                            public void onResnapshotRequired(String reason) {
                            }
                        });
                        try {
                            Assert.assertTrue(checked.await(5, TimeUnit.SECONDS));
                            Assert.assertTrue("re-entrancy guard failures: " + failures, failures.isEmpty());
                            awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);
                            // Rejected setState / setQuorumUnavailable must not have mutated state.
                            LookupResult lookup = client.lookupFresh(5_000L);
                            Assert.assertTrue(lookup.isOk());
                            Assert.assertEquals(1L, lookup.cursor().index());
                        } finally {
                            c5.setAfterWatchSnapshotSendHook(null);
                            handle.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                }

                // Case 3a-pre: beforeWatchRegisterHook enforces the same re-entrancy guard and
                // interruptible close() contract as afterWatchRegisterHook (exiting before
                // activeWatches.add with zero frames emitted).
                TestC5DiscoveryServer c5Before = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                SSLSocket rawWatchBefore = null;
                try {
                    DiscoverySnapshot snapBefore = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));
                    c5Before.setState(cursor(1L), snapBefore);
                    CountDownLatch inBeforeHook = new CountDownLatch(1);
                    CountDownLatch neverReleasedBefore = new CountDownLatch(1);
                    AtomicBoolean beforeHookInterrupted = new AtomicBoolean(false);
                    CountDownLatch beforeHookExited = new CountDownLatch(1);
                    List<String> beforeHookFailures = new CopyOnWriteArrayList<>();

                    c5Before.setBeforeWatchRegisterHook(session -> {
                        assertThrowsIse(beforeHookFailures, "revokeIdentity", () -> c5Before.revokeIdentity("client.internal"));
                        assertThrowsIse(beforeHookFailures, "setState", () -> c5Before.setState(cursor(2L), snapBefore));
                        inBeforeHook.countDown();
                        try {
                            neverReleasedBefore.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            beforeHookInterrupted.set(true);
                            Thread.currentThread().interrupt();
                        } finally {
                            beforeHookExited.countDown();
                        }
                    });

                    SSLContext clientSslBefore = buildTrustOnlyClientSslContext(ca);
                    rawWatchBefore = (SSLSocket) clientSslBefore.getSocketFactory().createSocket();
                    rawWatchBefore.connect(new InetSocketAddress("127.0.0.1", c5Before.getPort()), 5_000);
                    rawWatchBefore.setEnabledProtocols(new String[]{"TLSv1.3"});
                    rawWatchBefore.setSoTimeout(5_000);
                    rawWatchBefore.startHandshake();
                    performWatchUpgradeAndSubscribe(rawWatchBefore);

                    Assert.assertTrue(inBeforeHook.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("beforeWatchRegisterHook re-entrancy failures: " + beforeHookFailures,
                            beforeHookFailures.isEmpty());
                    long closeStartNanos = System.nanoTime();
                    c5Before.close();
                    long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    Assert.assertTrue("close() must not hang on blocked beforeWatchRegisterHook, took " + closeElapsedMs + "ms",
                            closeElapsedMs < 2_000L);
                    Assert.assertTrue("beforeWatchRegisterHook thread must exit when interrupted by close()",
                            beforeHookExited.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("close() must interrupt blocked beforeWatchRegisterHook thread",
                            beforeHookInterrupted.get());

                    int firstByte = -1;
                    try {
                        firstByte = rawWatchBefore.getInputStream().read();
                    } catch (SocketTimeoutException e) {
                        Assert.fail("server must close watch socket promptly after close()");
                    } catch (IOException expectedOnAbruptClose) {
                        // Connection reset / SSL close before any frame bytes is valid shutdown EOF.
                    }
                    Assert.assertEquals("shutdown during beforeWatchRegisterHook must emit zero wire frames before EOF",
                            -1, firstByte);
                } finally {
                    c5Before.close();
                    if (rawWatchBefore != null) {
                        try {
                            rawWatchBefore.close();
                        } catch (IOException ignored) {
                        }
                    }
                }

                // Case 3a: close() while a watch thread is blocked inside an interruptible
                // afterWatchRegisterHook (holding stateLock) interrupts the hook, completes
                // promptly, and closes the wire stream with zero frames emitted.
                TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                SSLSocket rawWatch = null;
                try {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    CountDownLatch inHook = new CountDownLatch(1);
                    CountDownLatch neverReleased = new CountDownLatch(1);
                    AtomicBoolean hookInterrupted = new AtomicBoolean(false);
                    CountDownLatch hookExited = new CountDownLatch(1);

                    c5.setAfterWatchRegisterHook(session -> {
                        inHook.countDown();
                        try {
                            neverReleased.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            hookInterrupted.set(true);
                            Thread.currentThread().interrupt();
                        } finally {
                            hookExited.countDown();
                        }
                    });

                    SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
                    rawWatch = (SSLSocket) clientSsl.getSocketFactory().createSocket();
                    rawWatch.connect(new InetSocketAddress("127.0.0.1", c5.getPort()), 5_000);
                    rawWatch.setEnabledProtocols(new String[]{"TLSv1.3"});
                    rawWatch.setSoTimeout(5_000);
                    rawWatch.startHandshake();
                    performWatchUpgradeAndSubscribe(rawWatch);

                    Assert.assertTrue(inHook.await(5, TimeUnit.SECONDS));
                    long closeStartNanos = System.nanoTime();
                    c5.close();
                    long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    Assert.assertTrue("close() must not hang waiting on blocked watch hook, took " + closeElapsedMs + "ms",
                            closeElapsedMs < 5_000L);
                    Assert.assertTrue("hook thread must exit promptly when interrupted by close()",
                            hookExited.await(5, TimeUnit.SECONDS));
                    Assert.assertTrue("close() must interrupt blocked hook thread", hookInterrupted.get());

                    int firstByte = -1;
                    try {
                        firstByte = rawWatch.getInputStream().read();
                    } catch (SocketTimeoutException e) {
                        Assert.fail("server must close watch socket promptly after close()");
                    } catch (IOException expectedOnAbruptClose) {
                        // Connection reset / SSL close before any frame bytes is valid shutdown EOF.
                    }
                    Assert.assertEquals("shutdown during attach must emit zero wire frames before EOF",
                            -1, firstByte);
                } finally {
                    if (rawWatch != null) {
                        try {
                            rawWatch.close();
                        } catch (IOException ignored) {
                        }
                    }
                    c5.close();
                }

                // Case 3b: close() while a watch thread holds WatchSession's monitor in a
                // non-interruptible afterWatchSnapshotSendHook must still return immediately
                // (proving WatchSession.closeQuietly() does not acquire the session monitor).
                TestC5DiscoveryServer c5b = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
                CoordinatorDiscoveryClient clientB = null;
                ManagedDiscoveryClient.WatchHandle handleB = null;
                CountDownLatch releaseUninterruptible = new CountDownLatch(1);
                CountDownLatch hookBExited = new CountDownLatch(1);
                try {
                    c5b.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    CountDownLatch inHookB = new CountDownLatch(1);

                    c5b.setAfterWatchSnapshotSendHook(session -> {
                        inHookB.countDown();
                        try {
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                            while (true) {
                                long remaining = deadline - System.nanoTime();
                                if (remaining <= 0L) {
                                    break;
                                }
                                try {
                                    if (releaseUninterruptible.await(remaining, TimeUnit.NANOSECONDS)) {
                                        break;
                                    }
                                } catch (InterruptedException ignored) {
                                    // Deliberately ignore interrupt to prove closeQuietly() does not
                                    // block on WatchSession's monitor.
                                }
                            }
                        } finally {
                            hookBExited.countDown();
                        }
                    });

                    String cfgB = "wss::discovery=127.0.0.1:" + c5b.getPort() + ";discovery_tls_roots=" + caPath + ";";
                    clientB = ManagedDiscoveryClient.fromConfig(cfgB);
                    handleB = clientB.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    });

                    Assert.assertTrue(inHookB.await(5, TimeUnit.SECONDS));
                    long closeStartNanos = System.nanoTime();
                    c5b.close();
                    long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                    Assert.assertTrue("close() must return without waiting on WatchSession monitor, took " + closeElapsedMs + "ms",
                            closeElapsedMs < 5_000L);
                    Assert.assertEquals("hook must still hold WatchSession monitor when close() returns",
                            1L, hookBExited.getCount());
                    releaseUninterruptible.countDown();
                    Assert.assertTrue("non-interruptible hook must exit once released",
                            hookBExited.await(5, TimeUnit.SECONDS));
                } finally {
                    releaseUninterruptible.countDown();
                    if (handleB != null) {
                        handleB.close();
                    }
                    if (clientB != null) {
                        clientB.close();
                    }
                    c5b.close();
                }
            } finally {
                executor.shutdownNow();
                Assert.assertTrue("test executor must terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testResnapshotAndRevocationFramesNotTruncatedByReaderLoop() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-resnapshot-race-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            // Build a single 1,208-byte client burst: 1 PING followed by 200 empty masked PONGs
            // (6 bytes each). Fits inside one TLS 1.3 record and inside TestC5DiscoveryServer's
            // 8 KiB BufferedInputStream so the server drains all bytes immediately without
            // leaving unconsumed kernel receive-buffer data (which triggers TCP RST on Windows).
            ByteArrayOutputStream burstBuf = new ByteArrayOutputStream(8 + 200 * 6);
            burstBuf.write(buildMaskedClientFrame(0x9, new byte[]{0x42, 0x24}));
            byte[] emptyPong = buildMaskedClientFrame(0xA, new byte[0]);
            for (int i = 0; i < 200; i++) {
                burstBuf.write(emptyPong);
            }
            byte[] pingAndPongBurst = burstBuf.toByteArray();

            // Part 1: sendResnapshotToAllWatches() while reader loop is actively draining PONGs.
            SSLContext trustOnlySsl = buildTrustOnlyClientSslContext(ca);
            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                for (int iter = 0; iter < 40; iter++) {
                    final int iteration = iter;
                    try (RawWatchConn w = openRawWatch(trustOnlySsl, c5.getPort(), null, 0)) {
                        RawFrame snap = w.readServerFrame();
                        Assert.assertEquals(0x1, snap.opcode);
                        Assert.assertTrue("expected snapshot frame, got: " + snap.text(),
                                snap.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                                () -> "activeWatchCount did not reach 1 at iter " + iteration);

                        w.writeRaw(pingAndPongBurst);
                        RawFrame pong = w.readServerFrame();
                        Assert.assertEquals("expected PONG reply to probe PING at iter " + iteration, 0xA, pong.opcode);

                        c5.sendResnapshotToAllWatches("watch_lagged");

                        RawFrame frame = readNextNonPongFrame(w);
                        Assert.assertEquals("resnapshot frame must not be truncated at iter " + iteration, 0x1, frame.opcode);
                        String text = frame.text();
                        Assert.assertTrue("expected resnapshot_required at iter " + iteration + ", got: " + text,
                                text.contains("\"kind\":\"resnapshot_required\"") && text.contains("\"watch_lagged\""));
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                            () -> "activeWatchCount did not return to 0 after resnapshot iter " + iteration);
                }
            }

            // Part 2: mTLS revokeIdentity() Close(1008) while reader loop is actively draining PONGs.
            for (int iter = 0; iter < 20; iter++) {
                final int iteration = iter;
                String san = "client-" + iteration + ".internal";
                CertAndKey clientCert = ManagedTestPki.issueLeaf(ca, "client-" + iteration, new String[]{san}, null, null);
                SSLContext mtlsSsl = buildMtlsClientSslContext(ca, clientCert);
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, ca, true, AUTH_ID, san)) {
                    c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                    try (RawWatchConn w = openRawWatch(mtlsSsl, c5.getPort(), san, 0)) {
                        RawFrame snap = w.readServerFrame();
                        Assert.assertEquals(0x1, snap.opcode);
                        Assert.assertTrue(snap.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                                () -> "activeWatchCount did not reach 1 at revoke iter " + iteration);

                        w.writeRaw(pingAndPongBurst);
                        RawFrame pong = w.readServerFrame();
                        Assert.assertEquals("expected PONG reply at revoke iter " + iteration, 0xA, pong.opcode);

                        c5.revokeIdentity(san);

                        RawFrame closeFrame = readNextNonPongFrame(w);
                        Assert.assertEquals("revocation Close(1008) must not be truncated at iter " + iteration,
                                0x8, closeFrame.opcode);
                        Assert.assertTrue("Close frame must carry 2-byte status code at iter " + iteration,
                                closeFrame.payload.length >= 2);
                        int code = ((closeFrame.payload[0] & 0xFF) << 8) | (closeFrame.payload[1] & 0xFF);
                        Assert.assertEquals("expected WS Close(1008) at iter " + iteration, 1008, code);
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                            () -> "activeWatchCount did not return to 0 after revoke iter " + iteration);
                }
            }
        });
    }

    @Test
    public void testCloseUnblocksStalledNonWatchAndBlockedWatchWritePromptly() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-close-unblock-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);

            // Part 1: Stalled non-watch TLS client blocked in server's readHttpHeaders().
            TestC5DiscoveryServer c5NonWatch = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
            SSLSocket stalledNonWatch = null;
            try {
                stalledNonWatch = (SSLSocket) clientSsl.getSocketFactory().createSocket();
                stalledNonWatch.connect(new InetSocketAddress("127.0.0.1", c5NonWatch.getPort()), 5_000);
                stalledNonWatch.setEnabledProtocols(new String[]{"TLSv1.3"});
                stalledNonWatch.setSoTimeout(3_000);
                stalledNonWatch.startHandshake();

                long closeStartNanos = System.nanoTime();
                c5NonWatch.close();
                long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                Assert.assertTrue("close() with stalled non-watch socket took " + closeElapsedMs + "ms",
                        closeElapsedMs < 2_000L);

                try {
                    int b = stalledNonWatch.getInputStream().read();
                    Assert.assertEquals("expected EOF on stalled non-watch socket after server close()", -1, b);
                } catch (SocketTimeoutException timeout) {
                    Assert.fail("server close() left stalled non-watch socket open until read timeout");
                } catch (IOException expectedOnAbruptClose) {
                    // Connection reset / SSL close after server closes rawSocket is expected.
                }
            } finally {
                if (stalledNonWatch != null) {
                    try {
                        stalledNonWatch.close();
                    } catch (IOException ignored) {
                    }
                }
                c5NonWatch.close();
            }

            // Part 2: Unread watch whose server-side setState() is blocked in TLS socketWrite0.
            // Closing the server must close rawSocket directly without deadlocking on JSSE's
            // SSLSocketOutputRecord lock or WatchSession's monitor.
            List<DiscoveryServer> bigCluster = new ArrayList<>(64);
            for (int i = 0; i < 64; i++) {
                bigCluster.add(replica(String.format("20000000-0000-4000-8000-%012d", i + 1), 19443 + i));
            }
            DiscoverySnapshot largeSnap = DiscoverySnapshot.noActive("none", bigCluster);

            TestC5DiscoveryServer c5BlockedWrite = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
            RawWatchConn unreadWatch = null;
            AtomicBoolean stopWriter = new AtomicBoolean(false);
            AtomicLong activeSetStateStartNanos = new AtomicLong(0L);
            Thread writer = null;
            try {
                c5BlockedWrite.setState(cursor(1L), largeSnap);
                unreadWatch = openRawWatch(clientSsl, c5BlockedWrite.getPort(), null, 4096);
                awaitTrue(() -> c5BlockedWrite.activeWatchCount() == 1, 5_000L,
                        () -> "unread watch did not become active");

                writer = new Thread(() -> {
                    long idx = 1L;
                    while (!stopWriter.get()) {
                        idx++;
                        activeSetStateStartNanos.set(System.nanoTime());
                        try {
                            c5BlockedWrite.setState(cursor(idx), largeSnap);
                        } finally {
                            activeSetStateStartNanos.set(0L);
                        }
                    }
                }, "test-c5-blocked-write-flood");
                writer.setDaemon(true);
                writer.start();

                final Thread wt = writer;
                awaitTrue(() -> {
                    long started = activeSetStateStartNanos.get();
                    return started != 0L
                            && (System.nanoTime() - started) >= TimeUnit.MILLISECONDS.toNanos(150)
                            && hasStackFrame(wt, "sendServerFrame");
                }, 10_000L, () -> "setState() writer never blocked inside sendServerFrame() on full TCP send buffer");

                stopWriter.set(true);
                long closeStartNanos = System.nanoTime();
                c5BlockedWrite.close();
                long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                Assert.assertTrue("close() while watch write is blocked took " + closeElapsedMs + "ms",
                        closeElapsedMs < 2_000L);

                writer.join(2_000L);
                Assert.assertFalse("blocked setState() writer must exit promptly after c5.close()",
                        writer.isAlive());
            } finally {
                stopWriter.set(true);
                if (unreadWatch != null) {
                    try {
                        unreadWatch.close();
                    } catch (IOException ignored) {
                    }
                }
                c5BlockedWrite.close();
                if (writer != null) {
                    writer.join(5_000L);
                }
            }

            // Part 3: Unread watch whose server-side sendRawFrameToAllWatches() is blocked inside
            // sendServerFrame(). Closing the server BEFORE closing the client socket must unblock
            // both server.close() and the stalled writer thread promptly on JDK 8 and JDK 11+.
            TestC5DiscoveryServer c5RawBlocked = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID);
            RawWatchConn unreadRawWatch = null;
            AtomicBoolean stopRawWriter = new AtomicBoolean(false);
            AtomicLong rawWritesCompleted = new AtomicLong(0L);
            Thread rawWriter = null;
            try {
                c5RawBlocked.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(replica(NODE_R1, 19443))));
                unreadRawWatch = openRawWatch(clientSsl, c5RawBlocked.getPort(), null, 4096);
                awaitTrue(() -> c5RawBlocked.activeWatchCount() == 1, 5_000L,
                        () -> "unread raw watch did not become active");

                final byte[] chunk = new byte[65536];
                rawWriter = new Thread(() -> {
                    while (!stopRawWriter.get()) {
                        c5RawBlocked.sendRawFrameToAllWatches(0x2, chunk);
                        rawWritesCompleted.incrementAndGet();
                    }
                }, "test-c5-blocked-raw-write-flood");
                rawWriter.setDaemon(true);
                rawWriter.start();

                final Thread rw = rawWriter;
                awaitTrue(() -> isBlockedInSendServerFrame(rw, rawWritesCompleted), 10_000L,
                        () -> "sendRawFrameToAllWatches() writer never blocked inside sendServerFrame()");

                stopRawWriter.set(true);
                long closeStartNanos = System.nanoTime();
                c5RawBlocked.close();
                long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);
                Assert.assertTrue("close() while sendRawFrameToAllWatches() is blocked took " + closeElapsedMs + "ms",
                        closeElapsedMs < 2_000L);

                rawWriter.join(2_000L);
                Assert.assertFalse("blocked sendRawFrameToAllWatches() writer must exit promptly after c5.close()",
                        rawWriter.isAlive());
            } finally {
                stopRawWriter.set(true);
                c5RawBlocked.close();
                if (unreadRawWatch != null) {
                    try {
                        unreadRawWatch.close();
                    } catch (IOException ignored) {
                    }
                }
                if (rawWriter != null) {
                    rawWriter.join(5_000L);
                }
            }
        });
    }

    @Test
    public void testLookupHookErrorClosesServerSocketPromptly() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-lookup-error-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                c5.setOnLookupHook(() -> {
                    throw new AssertionError("injected lookup hook error");
                });

                try (RawWatchConn conn = openUpgradedRawConn(clientSsl, c5.getPort(), null, 0)) {
                    conn.socket.setSoTimeout(3_000);
                    long startNanos = System.nanoTime();
                    conn.sendLookupRequest();
                    try {
                        int b = conn.in.read();
                        Assert.assertEquals("expected EOF after server lookup hook Error, got byte " + b, -1, b);
                    } catch (SocketTimeoutException timeout) {
                        Assert.fail("server leaked open socket after Error in onLookupHook until client read timeout");
                    } catch (IOException expectedOnAbruptClose) {
                        // Connection reset / SSL close after server closes rawSocket is expected.
                    }
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    Assert.assertTrue("peer must observe socket close promptly, took " + elapsedMs + "ms",
                            elapsedMs < 1_500L);
                }
            }
        });
    }

    @Test
    public void testUnavailableWatchNeverCountsAsActiveAndReleasesWatchSlot() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-unavail-slot-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setLimitsPerIdentity(100, 1);
                c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));
                c5.setQuorumUnavailable(true);

                for (int i = 0; i < 10; i++) {
                    try (RawWatchConn w = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame reply = w.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected authority_unavailable at attempt " + i + ", got: " + reply.text(),
                                reply.text().contains("\"authority_unavailable\""));
                        Assert.assertEquals("unavailable watch must never count as active", 0, c5.activeWatchCount());
                        Assert.assertEquals("unavailable watch must not consume watch capacity", 0, c5.refusedWatchCount());
                    }
                }

                c5.setQuorumUnavailable(false);
                try (RawWatchConn w1 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                    RawFrame snap1 = w1.readServerFrame();
                    Assert.assertEquals(0x1, snap1.opcode);
                    Assert.assertTrue("w1 must receive snapshot, got: " + snap1.text(),
                            snap1.text().contains("\"kind\":\"snapshot\""));
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                            () -> "w1 did not become active");

                    // Prove no slot underflow: while w1 holds the single watch slot, w2 must be refused.
                    try (RawWatchConn w2 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame refused = w2.readServerFrame();
                        Assert.assertEquals(0x1, refused.opcode);
                        Assert.assertTrue("w2 must be refused with capacity_exhausted, got: " + refused.text(),
                                refused.text().contains("\"code\":\"capacity_exhausted\""));
                        Assert.assertEquals(1, c5.refusedWatchCount());
                    }
                }
                awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                        () -> "activeWatchCount did not return to 0 after closing w1");
            }
        });
    }

    @Test
    public void testWatchSlotReleasedBeforeServerInitiatedResnapshotClose() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-resnapshot-slot-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setLimitsPerIdentity(100, 1);
                c5.setState(cursor(1L), DiscoverySnapshot.noActive("none", Collections.singletonList(r1)));

                for (int iter = 0; iter < 15; iter++) {
                    final int iteration = iter;
                    try (RawWatchConn w1 = openRawWatch(clientSsl, c5.getPort(), null, 0);
                         RawWatchConn w2 = openUpgradedRawConn(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame snap1 = w1.readServerFrame();
                        Assert.assertEquals(0x1, snap1.opcode);
                        Assert.assertTrue(snap1.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                                () -> "w1 did not become active at iter " + iteration);

                        c5.sendResnapshotToAllWatches("watch_lagged");

                        RawFrame resnap = w1.readServerFrame();
                        Assert.assertEquals(0x1, resnap.opcode);
                        Assert.assertTrue("expected resnapshot_required at iter " + iteration + ", got: " + resnap.text(),
                                resnap.text().contains("\"kind\":\"resnapshot_required\""));

                        // Keep w1 open and immediately subscribe w2: watch slot must already be freed
                        // before resnapshot_required was emitted.
                        w2.sendWatchSubscribe();
                        RawFrame snap2 = w2.readServerFrame();
                        Assert.assertEquals(0x1, snap2.opcode);
                        Assert.assertTrue("w2 must attach without capacity_exhausted at iter " + iteration + ", got: " + snap2.text(),
                                snap2.text().contains("\"kind\":\"snapshot\""));
                        Assert.assertEquals("zero spurious capacity refusals expected at iter " + iteration,
                                0, c5.refusedWatchCount());
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                            () -> "activeWatchCount did not return to 0 after slot-release iter " + iteration);
                }

                // Prove no watch-slot underflow after 15 immediate handoffs.
                try (RawWatchConn w1 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                    RawFrame snap1 = w1.readServerFrame();
                    Assert.assertEquals(0x1, snap1.opcode);
                    Assert.assertTrue(snap1.text().contains("\"kind\":\"snapshot\""));
                    awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                            () -> "final w1 did not become active");

                    try (RawWatchConn w2 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame refused = w2.readServerFrame();
                        Assert.assertEquals(0x1, refused.opcode);
                        Assert.assertTrue("final w2 must see capacity_exhausted, got: " + refused.text(),
                                refused.text().contains("\"code\":\"capacity_exhausted\""));
                        Assert.assertEquals(1, c5.refusedWatchCount());
                    }
                }
                awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                        () -> "activeWatchCount did not return to 0 after final check");
            }
        });
    }

    @Test
    public void testSetStateNonOkOrNullResnapshotsWatchesAndPreservesContinuity() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-setstate-nonok").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-nonok-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            SSLContext clientSsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);
            DiscoverySnapshot snap = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));

            // Part 1: ok(1) -> setState(c2, unavailable("quorum_degraded")) -> ok(3) -> ok(4)
            // using CoordinatorDiscoveryClient end-to-end watch + lookup + watch-slot check.
            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setLimitsPerIdentity(100, 1);
                c5.setState(cursor(1L), snap);

                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                    BlockingQueue<Long> cursors = new LinkedBlockingQueue<>();
                    BlockingQueue<String> resnapshots = new LinkedBlockingQueue<>();
                    ManagedDiscoveryClient.WatchHandle handle = client.watch(null, new ManagedDiscoveryClient.WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            cursors.add(Long.valueOf(cursor.index()));
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                            resnapshots.add(reason);
                        }
                    });
                    try {
                        Assert.assertEquals(Long.valueOf(1L), cursors.poll(5, TimeUnit.SECONDS));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(cursor(2L), LookupResult.unavailable("quorum_degraded"));

                        Assert.assertEquals("non-OK setState must emit resnapshot_required with custom reason",
                                "quorum_degraded", resnapshots.poll(5, TimeUnit.SECONDS));
                        awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);

                        LookupResult unavailLookup = client.lookupFresh(5_000L);
                        Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, unavailLookup.outcome());
                        Assert.assertEquals("quorum_degraded", unavailLookup.reason());

                        c5.setState(cursor(3L), snap);
                        Assert.assertEquals("reconnected watch must receive snapshot(3) without continuity break",
                                Long.valueOf(3L), cursors.poll(5, TimeUnit.SECONDS));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(cursor(4L), snap);
                        Assert.assertEquals("subsequent event(3 -> 4) must maintain continuity",
                                Long.valueOf(4L), cursors.poll(5, TimeUnit.SECONDS));
                        Assert.assertTrue("expected no extra resnapshots after quorum_degraded, got: " + resnapshots,
                                resnapshots.isEmpty());
                        Assert.assertEquals("non-OK resnapshot must release watch slot without capacity refusal",
                                0, c5.refusedWatchCount());
                    } finally {
                        handle.close();
                    }
                }
                awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
            }

            // Part 2: ok(1) -> setState(null, unavailable("custom_unavail")) -> ok(3) -> ok(4),
            // plus refused with null cursor, null state, and null cursor with OK state.
            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setLimitsPerIdentity(100, 1);
                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                    // 2a: null cursor + unavailable("custom_unavail")
                    c5.setState(cursor(1L), snap);
                    try (RawWatchConn w1 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame s1 = w1.readServerFrame();
                        Assert.assertTrue(s1.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(null, LookupResult.unavailable("custom_unavail"));
                        RawFrame resnap = w1.readServerFrame();
                        Assert.assertEquals(0x1, resnap.opcode);
                        Assert.assertTrue("expected custom_unavail resnapshot, got: " + resnap.text(),
                                resnap.text().contains("\"kind\":\"resnapshot_required\"")
                                        && resnap.text().contains("\"reason\":\"custom_unavail\""));
                        RawFrame closeFrame = w1.readServerFrame();
                        Assert.assertEquals(0x8, closeFrame.opcode);
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);

                    LookupResult nullCursorUnavail = client.lookupFresh(5_000L);
                    Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, nullCursorUnavail.outcome());
                    Assert.assertEquals("custom_unavail", nullCursorUnavail.reason());

                    // Watch attaching while unavailable(custom_unavail) gets unavailable with custom reason,
                    // releases watch slot, and closes server-side TLS promptly even while peer stays open.
                    try (RawWatchConn wUnavail = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame reply = wUnavail.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected unavailable(custom_unavail), got: " + reply.text(),
                                reply.text().contains("\"outcome\":\"unavailable\"")
                                        && reply.text().contains("\"reason\":\"custom_unavail\""));
                        RawFrame closeFrame = wUnavail.readServerFrame();
                        Assert.assertEquals(0x8, closeFrame.opcode);
                        // Keep wUnavail open without sending TLS close_notify; server must finish
                        // closeTlsSocketPromptly() and remove openSocket well under 2s (not 5s SO_TIMEOUT).
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "non-publishable watch attach stalled in server socket.close()");
                    }

                    // Transition back to ok(3) then ok(4) -> new watch sees snapshot(3) then event(3 -> 4).
                    c5.setState(cursor(3L), snap);
                    try (RawWatchConn w3 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame s3 = w3.readServerFrame();
                        Assert.assertTrue("expected snapshot at index 3, got: " + s3.text(),
                                s3.text().contains("\"kind\":\"snapshot\"") && s3.text().contains("\"index\":\"3\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(cursor(4L), snap);
                        RawFrame ev4 = w3.readServerFrame();
                        Map<String, Object> ev4Obj = StrictMc1Json.parseObject(ev4.payload, StrictMc1Json.MAX_WIRE_JSON_BYTES);
                        Assert.assertEquals("event", ev4Obj.get("kind"));
                        Assert.assertEquals(
                                cursor(3L),
                                ManagedCursor.fromJsonMap(StrictMc1Json.requireObject(ev4Obj, "previous_cursor", "event"))
                        );
                        Assert.assertEquals(
                                cursor(4L),
                                ManagedCursor.fromJsonMap(StrictMc1Json.requireObject(ev4Obj, "cursor", "event"))
                        );

                        // 2b: null cursor + refused("authority_mismatch", "") (empty reason falls back to errorCode)
                        c5.setState(null, LookupResult.refused("authority_mismatch", ""));
                        RawFrame refResnap = w3.readServerFrame();
                        Assert.assertTrue("expected refused resnapshot, got: " + refResnap.text(),
                                refResnap.text().contains("\"kind\":\"resnapshot_required\"")
                                        && refResnap.text().contains("\"reason\":\"authority_mismatch\""));
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);

                    LookupResult refusedLookup = client.lookupFresh(5_000L);
                    Assert.assertEquals(LookupResult.Outcome.REFUSED, refusedLookup.outcome());
                    Assert.assertEquals("authority_mismatch", refusedLookup.reason());

                    try (RawWatchConn wRefused = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame reply = wRefused.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected refused(authority_mismatch), got: " + reply.text(),
                                reply.text().contains("\"outcome\":\"refused\"")
                                        && reply.text().contains("\"reason\":\"authority_mismatch\""));
                    }

                    // 2c: non-null cursor + null state (resnapshot + lookup + watch attach)
                    c5.setState(cursor(5L), snap);
                    try (RawWatchConn w5 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame s5 = w5.readServerFrame();
                        Assert.assertTrue(s5.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(cursor(6L), (LookupResult) null);
                        RawFrame nullStateResnap = w5.readServerFrame();
                        Assert.assertTrue("expected authority_unavailable resnapshot on null state, got: " + nullStateResnap.text(),
                                nullStateResnap.text().contains("\"kind\":\"resnapshot_required\"")
                                        && nullStateResnap.text().contains("\"reason\":\"authority_unavailable\""));
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                    LookupResult nullStateLookup = client.lookupFresh(500L);
                    Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, nullStateLookup.outcome());
                    Assert.assertEquals("authority_unavailable", nullStateLookup.reason());
                    Assert.assertTrue("expected wire authority_unavailable reply, not transport error: " + nullStateLookup.failure(),
                            nullStateLookup.isQuorumUnavailable());
                    Assert.assertNull(nullStateLookup.failureCause());
                    try (RawWatchConn wNullState = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame reply = wNullState.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected unavailable(authority_unavailable) for null state, got: " + reply.text(),
                                reply.text().contains("\"outcome\":\"unavailable\"")
                                        && reply.text().contains("\"reason\":\"authority_unavailable\""));
                    }

                    // 2d: null cursor + OK LookupResult (must not throw NPE, must resnapshot & close,
                    // and lookup/attach must report authority_unavailable)
                    c5.setState(cursor(7L), snap);
                    try (RawWatchConn w7 = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame s7 = w7.readServerFrame();
                        Assert.assertTrue(s7.text().contains("\"kind\":\"snapshot\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L);

                        c5.setState(null, LookupResult.ok(snap, cursor(8L)));
                        RawFrame nullCursorOkResnap = w7.readServerFrame();
                        Assert.assertTrue("expected authority_unavailable resnapshot on null cursor, got: " + nullCursorOkResnap.text(),
                                nullCursorOkResnap.text().contains("\"kind\":\"resnapshot_required\"")
                                        && nullCursorOkResnap.text().contains("\"reason\":\"authority_unavailable\""));
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
                    LookupResult nullCursorOkLookup = client.lookupFresh(500L);
                    Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, nullCursorOkLookup.outcome());
                    Assert.assertEquals("authority_unavailable", nullCursorOkLookup.reason());
                    Assert.assertTrue("expected wire authority_unavailable reply, not transport error: " + nullCursorOkLookup.failure(),
                            nullCursorOkLookup.isQuorumUnavailable());
                    Assert.assertNull(nullCursorOkLookup.failureCause());
                    try (RawWatchConn wNullCursorOk = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                        RawFrame reply = wNullCursorOk.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected unavailable(authority_unavailable) for null cursor, got: " + reply.text(),
                                reply.text().contains("\"outcome\":\"unavailable\"")
                                        && reply.text().contains("\"reason\":\"authority_unavailable\""));
                    }

                    // 2e: setState(...) while quorumUnavailable == true preserves quorumUnavailable precedence.
                    c5.setState(cursor(9L), snap);
                    c5.setQuorumUnavailable(true);
                    c5.setState(null, LookupResult.refused("should_not_override"));
                    LookupResult quorumOverridesRefused = client.lookupFresh(500L);
                    Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, quorumOverridesRefused.outcome());
                    Assert.assertEquals("authority_unavailable", quorumOverridesRefused.reason());
                    Assert.assertTrue("expected wire authority_unavailable reply, not transport error: " + quorumOverridesRefused.failure(),
                            quorumOverridesRefused.isQuorumUnavailable());
                    Assert.assertNull(quorumOverridesRefused.failureCause());

                    c5.setState(cursor(10L), snap);
                    LookupResult quorumOverridesOk = client.lookupFresh(500L);
                    Assert.assertEquals(LookupResult.Outcome.UNAVAILABLE, quorumOverridesOk.outcome());
                    Assert.assertEquals("authority_unavailable", quorumOverridesOk.reason());
                    Assert.assertTrue("expected wire authority_unavailable reply, not transport error: " + quorumOverridesOk.failure(),
                            quorumOverridesOk.isQuorumUnavailable());
                    Assert.assertNull(quorumOverridesOk.failureCause());

                    c5.setQuorumUnavailable(false);
                    LookupResult restoredLookup = client.lookupFresh(5_000L);
                    Assert.assertTrue(restoredLookup.isOk());
                    Assert.assertEquals(10L, restoredLookup.cursor().index());
                    Assert.assertEquals("all non-OK transitions must release watch slots", 0, c5.refusedWatchCount());
                }
            }

            // Part 3: Concurrent non-OK setState(2, unavailable) followed by setState(3, ok) while
            // handleWatch() holds the session monitor in afterWatchSnapshotSendHook.
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setState(cursor(1L), snap);
                CountDownLatch inAfterHook = new CountDownLatch(1);
                CountDownLatch releaseAfterHook = new CountDownLatch(1);
                AtomicReference<TestC5DiscoveryServer.WatchSessionProbe> sessionProbeRef = new AtomicReference<>();
                c5.setAfterWatchSnapshotSendHook(session -> {
                    sessionProbeRef.set(session);
                    inAfterHook.countDown();
                    try {
                        releaseAfterHook.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                try (RawWatchConn w = openRawWatch(clientSsl, c5.getPort(), null, 0)) {
                    try {
                        RawFrame s1 = w.readServerFrame();
                        Assert.assertTrue(s1.text().contains("\"kind\":\"snapshot\""));
                        Assert.assertTrue(inAfterHook.await(5, TimeUnit.SECONDS));

                        AtomicReference<Thread> tUnavailRef = new AtomicReference<>();
                        Future<?> fUnavail = executor.submit(() -> {
                            tUnavailRef.set(Thread.currentThread());
                            c5.setState(cursor(2L), LookupResult.unavailable("quorum_degraded"));
                        });
                        awaitTrue(() -> {
                            Thread t = tUnavailRef.get();
                            return fUnavail.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                        }, 5_000L);
                        Assert.assertFalse("setState(nonOk) must wait on session monitor", fUnavail.isDone());

                        AtomicReference<Thread> tOkRef = new AtomicReference<>();
                        Future<?> fOk = executor.submit(() -> {
                            tOkRef.set(Thread.currentThread());
                            c5.setState(cursor(3L), snap);
                        });
                        awaitTrue(() -> {
                            Thread t = tOkRef.get();
                            return fOk.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                        }, 5_000L);
                        Assert.assertFalse("setState(3, ok) must wait behind setState(2, nonOk) on eventBroadcastLock",
                                fOk.isDone());

                        long releaseNanos = System.nanoTime();
                        releaseAfterHook.countDown();
                        fUnavail.get(2, TimeUnit.SECONDS);
                        fOk.get(2, TimeUnit.SECONDS);
                        long closeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releaseNanos);
                        Assert.assertTrue("post-snapshot non-OK close must not stall for 5s SO_TIMEOUT, took " + closeElapsedMs + "ms",
                                closeElapsedMs < 2_000L);
                        Assert.assertFalse("handleWatch post-snapshot check must close session without ever marking snapshotSent=true",
                                sessionProbeRef.get().wasEstablished());

                        RawFrame resnap = w.readServerFrame();
                        Assert.assertEquals(0x1, resnap.opcode);
                        Assert.assertTrue("watch must receive resnapshot_required, never stale event(2 -> 3): " + resnap.text(),
                                resnap.text().contains("\"kind\":\"resnapshot_required\"")
                                        && resnap.text().contains("\"reason\":\"quorum_degraded\""));
                        RawFrame closeFrame = w.readServerFrame();
                        Assert.assertEquals(0x8, closeFrame.opcode);
                        Assert.assertEquals(0, c5.activeWatchCount());
                    } finally {
                        releaseAfterHook.countDown();
                        c5.setAfterWatchSnapshotSendHook(null);
                    }
                }
            } finally {
                executor.shutdownNow();
                Assert.assertTrue("test executor must terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testRevokeIdentityLinearizesWithAttachingWatch() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CertAndKey ca = ManagedTestPki.createCa("c5-revoke-race-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            String sanPostUpgrade = "client-post-upgrade.internal";
            String sanMidRegister = "client-mid-register.internal";
            String sanAfterSnap = "client-after-snap.internal";
            CertAndKey certPostUpgrade = ManagedTestPki.issueLeaf(
                    ca, "client-post-upgrade", new String[]{sanPostUpgrade}, null, null);
            CertAndKey certMidRegister = ManagedTestPki.issueLeaf(
                    ca, "client-mid-register", new String[]{sanMidRegister}, null, null);
            CertAndKey certAfterSnap = ManagedTestPki.issueLeaf(
                    ca, "client-after-snap", new String[]{sanAfterSnap}, null, null);
            SSLContext sslPostUpgrade = buildMtlsClientSslContext(ca, certPostUpgrade);
            SSLContext sslMidRegister = buildMtlsClientSslContext(ca, certMidRegister);
            SSLContext sslAfterSnap = buildMtlsClientSslContext(ca, certAfterSnap);
            DiscoveryServer r1 = replica(NODE_R1, 19443);
            DiscoverySnapshot snap = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(
                    coordCert, ca, true, AUTH_ID, sanPostUpgrade, sanMidRegister, sanAfterSnap)) {
                c5.setLimitsPerIdentity(100, 1);
                c5.setState(cursor(1L), snap);

                // Null SAN fails fast with NullPointerException.
                try {
                    c5.revokeIdentity(null);
                    Assert.fail("revokeIdentity(null) must throw NullPointerException");
                } catch (NullPointerException expected) {
                    // expected
                }

                // Case 1 (black-box): Two connections upgrade to WebSocket while SAN is valid;
                // revokeIdentity() returns BEFORE either sends watch subscribe.
                // Both attaching watches must receive Close(1008) with ZERO snapshot frames, and
                // keeping the first open while subscribing the second (with maxWatches = 1) proves
                // the pre-snapshot revocation path releases its watch slot before sending Close(1008).
                try (RawWatchConn preUpgraded1 = openUpgradedRawConn(sslPostUpgrade, c5.getPort(), sanPostUpgrade, 0);
                     RawWatchConn preUpgraded2 = openUpgradedRawConn(sslPostUpgrade, c5.getPort(), sanPostUpgrade, 0)) {
                    c5.revokeIdentity(sanPostUpgrade);

                    preUpgraded1.sendWatchSubscribe();
                    RawFrame firstFrame1 = preUpgraded1.readServerFrame();
                    Assert.assertEquals("revoked watch 1 must receive Close(1008), never an initial snapshot",
                            0x8, firstFrame1.opcode);
                    Assert.assertTrue("Close frame must carry 2-byte status code", firstFrame1.payload.length >= 2);
                    int closeCode1 = ((firstFrame1.payload[0] & 0xFF) << 8) | (firstFrame1.payload[1] & 0xFF);
                    Assert.assertEquals(1008, closeCode1);

                    // Keep preUpgraded1 open and immediately subscribe preUpgraded2 under maxWatches=1.
                    preUpgraded2.sendWatchSubscribe();
                    RawFrame firstFrame2 = preUpgraded2.readServerFrame();
                    Assert.assertEquals("revoked watch 2 must receive Close(1008), not capacity_exhausted",
                            0x8, firstFrame2.opcode);
                    Assert.assertTrue("Close frame must carry 2-byte status code", firstFrame2.payload.length >= 2);
                    int closeCode2 = ((firstFrame2.payload[0] & 0xFF) << 8) | (firstFrame2.payload[1] & 0xFF);
                    Assert.assertEquals(1008, closeCode2);

                    Assert.assertEquals(0, c5.activeWatchCount());
                    Assert.assertEquals("pre-snapshot revocation must release watch slot before Close(1008)",
                            0, c5.refusedWatchCount());
                }

                // Case 2 (#217 exact race window): handleWatch() has passed revokedSans.contains(principal)
                // inside synchronized (stateLock) and paused in beforeWatchRegisterHook right before
                // activeWatches.add(session). revokeIdentity() MUST block on stateLock until handleWatch()
                // finishes registration, and MUST NOT return until the session is closed with Close(1008).
                // Simultaneously, a second pre-upgraded connection subscribing after revokeIdentity()
                // returns must receive zero snapshot frames.
                CountDownLatch inBeforeRegister = new CountDownLatch(1);
                CountDownLatch releaseBeforeRegister = new CountDownLatch(1);
                AtomicBoolean hookSawActive = new AtomicBoolean(true);
                c5.setBeforeWatchRegisterHook(session -> {
                    hookSawActive.set(session.isActive());
                    inBeforeRegister.countDown();
                    try {
                        releaseBeforeRegister.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                try (RawWatchConn preUpgradedAfter = openUpgradedRawConn(sslMidRegister, c5.getPort(), sanMidRegister, 0);
                     RawWatchConn racingWatch = openRawWatch(sslMidRegister, c5.getPort(), sanMidRegister, 0)) {
                    try {
                        Assert.assertTrue("handleWatch must pause in beforeWatchRegisterHook",
                                inBeforeRegister.await(5, TimeUnit.SECONDS));
                        Assert.assertFalse("session must not be active inside beforeWatchRegisterHook",
                                hookSawActive.get());

                        AtomicReference<Thread> revokeThreadRef = new AtomicReference<>();
                        Future<?> revokeFuture = executor.submit(() -> {
                            revokeThreadRef.set(Thread.currentThread());
                            c5.revokeIdentity(sanMidRegister);
                        });
                        awaitTrue(() -> {
                            Thread t = revokeThreadRef.get();
                            return revokeFuture.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                        }, 5_000L);
                        Assert.assertFalse("revokeIdentity must block on stateLock while handleWatch registers",
                                revokeFuture.isDone());

                        long releaseNanos = System.nanoTime();
                        releaseBeforeRegister.countDown();
                        revokeFuture.get(2, TimeUnit.SECONDS);
                        long revokeElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releaseNanos);
                        Assert.assertTrue("revokeIdentity() during attach must close promptly, took " + revokeElapsedMs + "ms",
                                revokeElapsedMs < 2_000L);

                        // Once revokeIdentity() has returned, the racing session is already closed
                        // (not active) and its Close(1008) frame has already been flushed.
                        Assert.assertEquals("activeWatchCount must be 0 when revokeIdentity() returns",
                                0, c5.activeWatchCount());

                        RawFrame f1 = racingWatch.readServerFrame();
                        Assert.assertEquals("racing watch linearized before revoke receives initial snapshot",
                                0x1, f1.opcode);
                        Assert.assertTrue(f1.text().contains("\"kind\":\"snapshot\""));
                        RawFrame f2 = racingWatch.readServerFrame();
                        Assert.assertEquals("racing watch must immediately receive Close(1008)", 0x8, f2.opcode);
                        int code2 = ((f2.payload[0] & 0xFF) << 8) | (f2.payload[1] & 0xFF);
                        Assert.assertEquals(1008, code2);

                        // Any watch attaching after revokeIdentity() returns must NEVER receive a snapshot.
                        preUpgradedAfter.sendWatchSubscribe();
                        RawFrame afterFirst = preUpgradedAfter.readServerFrame();
                        Assert.assertEquals("post-revoke watch must receive Close(1008), never a snapshot",
                                0x8, afterFirst.opcode);
                        int afterCode = ((afterFirst.payload[0] & 0xFF) << 8) | (afterFirst.payload[1] & 0xFF);
                        Assert.assertEquals(1008, afterCode);
                        Assert.assertEquals(0, c5.activeWatchCount());
                        Assert.assertEquals("watch slot must be released before Close(1008)", 0, c5.refusedWatchCount());
                    } finally {
                        releaseBeforeRegister.countDown();
                        c5.setBeforeWatchRegisterHook(null);
                    }
                }

                // Case 3: handleWatch() has sent the initial snapshot and is paused inside
                // afterWatchSnapshotSendHook (still holding WatchSession's monitor, snapshotSent=false).
                // revokeIdentity() MUST block on WatchSession's monitor rather than returning early,
                // and handleWatch()'s post-snapshot check must emit Close(1008) promptly without ever
                // marking snapshotSent=true.
                CountDownLatch inAfterSnap = new CountDownLatch(1);
                CountDownLatch releaseAfterSnap = new CountDownLatch(1);
                AtomicReference<TestC5DiscoveryServer.WatchSessionProbe> afterSnapProbeRef = new AtomicReference<>();
                c5.setAfterWatchSnapshotSendHook(session -> {
                    afterSnapProbeRef.set(session);
                    inAfterSnap.countDown();
                    try {
                        releaseAfterSnap.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                try (RawWatchConn snapWatch = openRawWatch(sslAfterSnap, c5.getPort(), sanAfterSnap, 0)) {
                    try {
                        RawFrame s1 = snapWatch.readServerFrame();
                        Assert.assertEquals(0x1, s1.opcode);
                        Assert.assertTrue(s1.text().contains("\"kind\":\"snapshot\""));
                        Assert.assertTrue(inAfterSnap.await(5, TimeUnit.SECONDS));

                        AtomicReference<Thread> revokeSnapThreadRef = new AtomicReference<>();
                        Future<?> revokeSnapFuture = executor.submit(() -> {
                            revokeSnapThreadRef.set(Thread.currentThread());
                            c5.revokeIdentity(sanAfterSnap);
                        });
                        awaitTrue(() -> {
                            Thread t = revokeSnapThreadRef.get();
                            return revokeSnapFuture.isDone() || (t != null && t.getState() == Thread.State.BLOCKED);
                        }, 5_000L);
                        Assert.assertFalse("revokeIdentity must wait on attaching WatchSession monitor before returning",
                                revokeSnapFuture.isDone());

                        long releaseSnapNanos = System.nanoTime();
                        releaseAfterSnap.countDown();
                        revokeSnapFuture.get(2, TimeUnit.SECONDS);
                        long revokeSnapElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releaseSnapNanos);
                        Assert.assertTrue("post-snapshot revoke close must not stall for 5s SO_TIMEOUT, took " + revokeSnapElapsedMs + "ms",
                                revokeSnapElapsedMs < 2_000L);
                        Assert.assertFalse("revoked attaching session must never be marked established",
                                afterSnapProbeRef.get().wasEstablished());
                        Assert.assertEquals(0, c5.activeWatchCount());

                        RawFrame closeAfterSnap = snapWatch.readServerFrame();
                        Assert.assertEquals("revoked attaching watch must immediately receive Close(1008)",
                                0x8, closeAfterSnap.opcode);
                        int closeAfterSnapCode = ((closeAfterSnap.payload[0] & 0xFF) << 8) | (closeAfterSnap.payload[1] & 0xFF);
                        Assert.assertEquals(1008, closeAfterSnapCode);
                    } finally {
                        releaseAfterSnap.countDown();
                        c5.setAfterWatchSnapshotSendHook(null);
                    }
                }

                // Subsequent new connection with revoked SAN is rejected at HTTP upgrade (403).
                try (RawWatchConn rejected = openUpgradedRawConn(sslMidRegister, c5.getPort(), sanMidRegister, 0)) {
                    Assert.fail("revoked SAN must be rejected at HTTP upgrade, got: " + rejected);
                } catch (IOException expected) {
                    Assert.assertTrue("expected HTTP 403 rejection, got: " + expected.getMessage(),
                            expected.getMessage() != null && expected.getMessage().contains("HTTP/1.1 403 "));
                }
            } finally {
                executor.shutdownNow();
                Assert.assertTrue("test executor must terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testRevokeIdentityFailsFastInOpenModeWithoutEvictingWatches() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-revoke-open-mode").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-revoke-open-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            SSLContext trustOnlySsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);
            DiscoverySnapshot snap = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));

            // Test both pure open mode (clientCa == null) and wantClientAuth open mode (clientCa != null).
            for (boolean withClientCa : new boolean[]{false, true}) {
                CertAndKey clientCa = withClientCa ? ca : null;
                String[] allowedSans = withClientCa ? new String[]{"client.internal"} : new String[0];
                try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, clientCa, false, AUTH_ID, allowedSans)) {
                    c5.setState(cursor(1L), snap);

                    try (RawWatchConn w1 = openRawWatch(trustOnlySsl, c5.getPort(), null, 0)) {
                        RawFrame s1 = w1.readServerFrame();
                        Assert.assertEquals(0x1, s1.opcode);
                        Assert.assertTrue("expected snapshot(1), got: " + s1.text(),
                                s1.text().contains("\"kind\":\"snapshot\"") && s1.text().contains("\"index\":\"1\""));
                        awaitTrue(() -> c5.activeWatchCount() == 1, 5_000L,
                                () -> "open-mode watch did not become active (withClientCa=" + withClientCa + ")");

                        // Calling revokeIdentity("127.0.0.1") on an open-mode server must fail fast
                        // without evicting the active IP watch or mutating revokedSans.
                        try {
                            c5.revokeIdentity("127.0.0.1");
                            Assert.fail("revokeIdentity() must fail fast with IllegalStateException in open mode");
                        } catch (IllegalStateException expected) {
                            Assert.assertTrue("expected requireMtls message, got: " + expected.getMessage(),
                                    expected.getMessage() != null
                                            && expected.getMessage().contains("requireMtls")
                                            && !expected.getMessage().contains("watch hook"));
                        }

                        // Mode check precedes argument null check (consistent with watch-hook precondition).
                        try {
                            c5.revokeIdentity(null);
                            Assert.fail("revokeIdentity(null) must still throw IllegalStateException in open mode");
                        } catch (IllegalStateException expected) {
                            Assert.assertTrue("expected requireMtls message, got: " + expected.getMessage(),
                                    expected.getMessage() != null && expected.getMessage().contains("requireMtls"));
                        }

                        Assert.assertEquals("failed revokeIdentity() must not evict active open-mode watch",
                                1, c5.activeWatchCount());

                        // Active open-mode watch must continue receiving events normally (not Close(1008)).
                        c5.setState(cursor(2L), snap);
                        RawFrame ev2 = w1.readServerFrame();
                        Assert.assertEquals("open-mode watch must receive event frame, not Close(1008)", 0x1, ev2.opcode);
                        Assert.assertTrue("expected event(2), got: " + ev2.text(),
                                ev2.text().contains("\"kind\":\"event\"") && ev2.text().contains("\"index\":\"2\""));

                        // Subsequent lookups and new watches from 127.0.0.1 continue to succeed.
                        String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";
                        try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                            LookupResult lookup = client.lookupFresh(5_000L);
                            Assert.assertTrue("open-mode lookup must still succeed after failed revokeIdentity()",
                                    lookup.isOk());
                            Assert.assertEquals(2L, lookup.cursor().index());
                        }
                        try (RawWatchConn w2 = openRawWatch(trustOnlySsl, c5.getPort(), null, 0)) {
                            RawFrame s2 = w2.readServerFrame();
                            Assert.assertEquals(0x1, s2.opcode);
                            Assert.assertTrue("second open-mode watch must receive snapshot(2), got: " + s2.text(),
                                    s2.text().contains("\"kind\":\"snapshot\"") && s2.text().contains("\"index\":\"2\""));
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L,
                            () -> "activeWatchCount did not return to 0");
                }
            }
        });
    }

    @Test
    public void testHandleClientRejectionAndExceptionClosesPromptlyWhenPeerStaysOpen() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Path dir = tmp.newFolder("c5-handle-client-prompt-close").toPath();
            CertAndKey ca = ManagedTestPki.createCa("c5-prompt-close-ca");
            CertAndKey coordCert = ManagedTestPki.issueLeaf(
                    ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
            Path caPath = ca.writeCert(dir, "ca.pem");
            SSLContext trustOnlySsl = buildTrustOnlyClientSslContext(ca);
            DiscoveryServer r1 = replica(NODE_R1, 19443);
            DiscoverySnapshot snap = DiscoverySnapshot.noActive("none", Collections.singletonList(r1));

            try (TestC5DiscoveryServer c5 = new TestC5DiscoveryServer(coordCert, null, false, AUTH_ID)) {
                c5.setState(cursor(1L), snap);
                c5.setExpectedCluster("prod");
                String cfg = "wss::discovery=127.0.0.1:" + c5.getPort() + ";discovery_tls_roots=" + caPath + ";";

                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(cfg)) {
                    // Case 1a: Pre-sessionPrincipal HTTP 409 authority_mismatch while peer stays open.
                    try (SSLSocket s = connectTls(trustOnlySsl, c5.getPort())) {
                        String req = "GET /v1/discovery HTTP/1.1\r\n"
                                + "Host: 127.0.0.1\r\n"
                                + "Upgrade: websocket\r\n"
                                + "Connection: Upgrade\r\n"
                                + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                                + "Sec-WebSocket-Version: 13\r\n"
                                + "X-QuestDB-Authority: 99999999-9999-4999-8999-999999999999\r\n\r\n";
                        String resp = sendHttpAndReadResponse(s, req);
                        Assert.assertTrue("expected HTTP 409 authority_mismatch, got: " + resp,
                                resp.startsWith("HTTP/1.1 409 ") && resp.contains("\"authority_mismatch\""));
                        // Keep s open without sending TLS close_notify.
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "HTTP 409 authority_mismatch stalled in server socket.close()");
                    }

                    // Case 1b: Pre-sessionPrincipal HTTP 400 forbidden header while peer stays open.
                    try (SSLSocket s = connectTls(trustOnlySsl, c5.getPort())) {
                        String req = "GET /v1/discovery HTTP/1.1\r\n"
                                + "Host: 127.0.0.1\r\n"
                                + "Authorization: Bearer forbidden\r\n\r\n";
                        String resp = sendHttpAndReadResponse(s, req);
                        Assert.assertTrue("expected HTTP 400 invalid_message, got: " + resp,
                                resp.startsWith("HTTP/1.1 400 ") && resp.contains("\"invalid_message\""));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "HTTP 400 forbidden header stalled in server socket.close()");
                    }

                    // Case 2: Post-sessionPrincipal HTTP 400 missing Sec-WebSocket-Key with tight
                    // maxSessionsPerIdentity=1; server must close socket and release session slot
                    // promptly while peer keeps socket open.
                    c5.setLimitsPerIdentity(1, 1);
                    try (SSLSocket s = connectTls(trustOnlySsl, c5.getPort())) {
                        String req = "GET /v1/discovery HTTP/1.1\r\n"
                                + "Host: 127.0.0.1\r\n\r\n";
                        String resp = sendHttpAndReadResponse(s, req);
                        Assert.assertTrue("expected HTTP 400 invalid_message, got: " + resp,
                                resp.startsWith("HTTP/1.1 400 ") && resp.contains("\"invalid_message\""));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "missing Sec-WebSocket-Key stalled in server socket.close()");
                        assertLookupSucceedsAndCloses(c5, client, "HTTP 400 missing Sec-WebSocket-Key");
                    }

                    // Case 3a: Post-sessionPrincipal WS refused (authority_mismatch) while peer stays open.
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        conn.sendLookupRequest("99999999-9999-4999-8999-999999999999", "prod");
                        RawFrame refused = conn.readServerFrame();
                        Assert.assertEquals(0x1, refused.opcode);
                        Assert.assertTrue("expected refused(authority_mismatch), got: " + refused.text(),
                                refused.text().contains("\"outcome\":\"refused\"")
                                        && refused.text().contains("\"reason\":\"authority_mismatch\""));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "WS authority_mismatch refused stalled in server socket.close()");
                        assertLookupSucceedsAndCloses(c5, client, "WS authority_mismatch");
                    }

                    // Case 3b: Post-sessionPrincipal WS refused (expectedCluster mismatch) while peer stays open.
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        conn.sendLookupRequest(AUTH_ID, "wrong-cluster");
                        RawFrame refused = conn.readServerFrame();
                        Assert.assertEquals(0x1, refused.opcode);
                        Assert.assertTrue("expected refused(not_authorized), got: " + refused.text(),
                                refused.text().contains("\"outcome\":\"refused\"")
                                        && refused.text().contains("\"reason\":\"not_authorized\""));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "WS expectedCluster refused stalled in server socket.close()");
                        assertLookupSucceedsAndCloses(c5, client, "WS cluster refusal");
                    }

                    // Case 4: Post-sessionPrincipal watch capacity_exhausted + Close(1008) while peer stays open.
                    c5.setLimitsPerIdentity(1, 0);
                    try (RawWatchConn conn = openRawWatch(trustOnlySsl, c5.getPort(), null, 0)) {
                        RawFrame err = conn.readServerFrame();
                        Assert.assertEquals(0x1, err.opcode);
                        Assert.assertTrue("expected capacity_exhausted error, got: " + err.text(),
                                err.text().contains("\"code\":\"capacity_exhausted\""));
                        RawFrame closeFrame = conn.readServerFrame();
                        Assert.assertEquals(0x8, closeFrame.opcode);
                        Assert.assertTrue("Close frame must carry 2-byte status code", closeFrame.payload.length >= 2);
                        int code = ((closeFrame.payload[0] & 0xFF) << 8) | (closeFrame.payload[1] & 0xFF);
                        Assert.assertEquals(1008, code);
                        Assert.assertEquals(1, c5.refusedWatchCount());

                        // Keep conn open without sending TLS close_notify.
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "watch capacity_exhausted stalled in server socket.close()");
                        assertLookupSucceedsAndCloses(c5, client, "watch capacity_exhausted");
                    }

                    // Case 5: RuntimeException in onLookupHook entering catch(Exception) while peer stays open.
                    c5.setLimitsPerIdentity(1, 1);
                    AtomicLong hookCalls = new AtomicLong(0);
                    c5.setOnLookupHook(() -> {
                        hookCalls.incrementAndGet();
                        throw new RuntimeException("injected lookup runtime exception");
                    });
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        conn.sendLookupRequest();
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "RuntimeException in onLookupHook stalled in server catch closeQuietly()");
                        Assert.assertEquals("onLookupHook must have executed once", 1L, hookCalls.get());
                        c5.setOnLookupHook(null);
                        assertLookupSucceedsAndCloses(c5, client, "onLookupHook RuntimeException");
                    } finally {
                        c5.setOnLookupHook(null);
                    }

                    // Case 6: Malformed JSON entering catch(Exception) while peer stays open.
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        sendMaskedClientTextFrame(conn.out, "{malformed-json".getBytes(StandardCharsets.UTF_8));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "malformed JSON catch(Exception) stalled in server closeQuietly()");
                        assertLookupSucceedsAndCloses(c5, client, "malformed JSON");
                    }

                    // Case 7: Client sends WS Close(1000) (msgText == null) but keeps TLS socket open.
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        conn.writeRaw(buildMaskedClientFrame(0x8, new byte[]{0x03, (byte) 0xE8}));
                        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                                () -> "msgText == null (client WS Close) stalled in server socket.close()");
                        assertLookupSucceedsAndCloses(c5, client, "client WS Close");
                    }

                    // Case 8: Normal lookup completion where peer sends WS Close(1000) after reading
                    // the reply but keeps the TLS socket open without TLS close_notify. Without
                    // closeTlsSocketPromptly(), socket.close() would stall for the 500ms lookup
                    // SO_TIMEOUT instead of closing in ~1-2ms.
                    try (RawWatchConn conn = openUpgradedRawConn(trustOnlySsl, c5.getPort(), null, 0)) {
                        conn.sendLookupRequest();
                        RawFrame reply = conn.readServerFrame();
                        Assert.assertEquals(0x1, reply.opcode);
                        Assert.assertTrue("expected lookup ok reply, got: " + reply.text(),
                                reply.text().contains("\"outcome\":\"ok\""));
                        conn.writeRaw(buildMaskedClientFrame(0x8, new byte[]{0x03, (byte) 0xE8}));
                        awaitTrue(() -> c5.openSocketCount() == 0, 350L,
                                () -> "normal lookup completion stalled in server socket.close() for 500ms SO_TIMEOUT");
                        assertLookupSucceedsAndCloses(c5, client, "normal lookup completion");
                    }
                }
            }
        });
    }

    private static void assertLookupSucceedsAndCloses(
            TestC5DiscoveryServer c5,
            CoordinatorDiscoveryClient client,
            String context
    ) throws Exception {
        LookupResult next = client.lookupFresh(5_000L);
        Assert.assertTrue("session slot must be released promptly after " + context + ": " + next.failure(),
                next.isOk());
        Assert.assertEquals("unexpected session refusal after " + context, 0, c5.refusedSessionCount());
        // Wait for the lookup worker to finish tearing down (decrementing sessionsByPrincipal and
        // removing rawSocket from openSockets) before the next maxSessionsPerIdentity=1 case opens
        // a non-retrying raw socket.
        awaitTrue(() -> c5.openSocketCount() == 0, 2_000L,
                () -> "lookup worker did not finish closing after " + context);
    }

    private static void assertThrowsIse(List<String> failures, String expectedMethod, Runnable action) {
        try {
            action.run();
            failures.add(expectedMethod + " did not throw IllegalStateException");
        } catch (IllegalStateException e) {
            if (e.getMessage() == null
                    || !e.getMessage().contains(expectedMethod)
                    || !e.getMessage().contains("watch hook")) {
                failures.add(expectedMethod + " threw unexpected message: " + e.getMessage());
            }
        } catch (Throwable t) {
            failures.add(expectedMethod + " threw " + t);
        }
    }

    private static void awaitTrue(Check cond, long timeoutMs) throws Exception {
        awaitTrue(cond, timeoutMs, () -> "condition not satisfied within " + timeoutMs + "ms");
    }

    private static void awaitTrue(Check cond, long timeoutMs, Supplier<String> message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (cond.ok()) {
                return;
            }
            Thread.sleep(20);
        }
        if (cond.ok()) {
            return;
        }
        Assert.fail(message.get());
    }

    private static SSLContext buildMtlsClientSslContext(CertAndKey ca, CertAndKey clientCert) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("client", clientCert.privateKey, new char[0], new Certificate[]{clientCert.cert, ca.cert});
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, new char[0]);

        KeyStore ts = KeyStore.getInstance("PKCS12");
        ts.load(null, null);
        ts.setCertificateEntry("ca", ca.cert);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);

        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static byte[] buildMaskedClientFrame(int opcode, byte[] payload) {
        int len = payload.length;
        if (len > 65535) {
            throw new IllegalArgumentException("masked client frame payload exceeds 65535 bytes: " + len);
        }
        byte[] mask = new byte[]{0x12, 0x34, 0x56, 0x78};
        int headerLen = (len <= 125 ? 2 : 4) + 4;
        byte[] frame = new byte[headerLen + len];
        frame[0] = (byte) (0x80 | (opcode & 0x0F));
        int off;
        if (len <= 125) {
            frame[1] = (byte) (0x80 | len);
            off = 2;
        } else {
            frame[1] = (byte) (0x80 | 126);
            frame[2] = (byte) ((len >>> 8) & 0xFF);
            frame[3] = (byte) (len & 0xFF);
            off = 4;
        }
        System.arraycopy(mask, 0, frame, off, 4);
        off += 4;
        for (int i = 0; i < len; i++) {
            frame[off + i] = (byte) (payload[i] ^ mask[i & 3]);
        }
        return frame;
    }

    private static SSLContext buildTrustOnlyClientSslContext(CertAndKey ca) throws Exception {
        KeyStore ts = KeyStore.getInstance("PKCS12");
        ts.load(null, null);
        ts.setCertificateEntry("ca", ca.cert);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ts);
        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(null, tmf.getTrustManagers(), new SecureRandom());
        return ctx;
    }

    private static SSLSocket connectTls(SSLContext ssl, int port) throws IOException {
        SSLSocket socket = (SSLSocket) ssl.getSocketFactory().createSocket();
        try {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
            socket.setEnabledProtocols(new String[]{"TLSv1.3"});
            socket.setSoTimeout(5_000);
            socket.startHandshake();
            return socket;
        } catch (Throwable t) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
            if (t instanceof IOException) {
                throw (IOException) t;
            }
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            if (t instanceof Error) {
                throw (Error) t;
            }
            throw new IOException(t);
        }
    }

    private static ManagedCursor cursor(long index) {
        return new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, index);
    }

    private static boolean hasStackFrame(Thread t, String methodName) {
        for (StackTraceElement e : t.getStackTrace()) {
            if (methodName.equals(e.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBlockedInSendServerFrame(Thread wt, AtomicLong writesCompleted) throws InterruptedException {
        if (!hasStackFrame(wt, "sendServerFrame")) {
            return false;
        }
        long before = writesCompleted.get();
        Thread.sleep(100);
        return writesCompleted.get() == before && hasStackFrame(wt, "sendServerFrame");
    }

    private static RawWatchConn openRawWatch(
            SSLContext ssl,
            int port,
            String identityHeader,
            int recvBufBytes
    ) throws IOException {
        RawWatchConn conn = openUpgradedRawConn(ssl, port, identityHeader, recvBufBytes);
        try {
            conn.sendWatchSubscribe();
            return conn;
        } catch (Throwable t) {
            try {
                conn.close();
            } catch (IOException ignored) {
            }
            if (t instanceof IOException) {
                throw (IOException) t;
            }
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            if (t instanceof Error) {
                throw (Error) t;
            }
            throw new IOException(t);
        }
    }

    private static RawWatchConn openUpgradedRawConn(
            SSLContext ssl,
            int port,
            String identityHeader,
            int recvBufBytes
    ) throws IOException {
        SSLSocket socket = (SSLSocket) ssl.getSocketFactory().createSocket();
        try {
            if (recvBufBytes > 0) {
                socket.setReceiveBufferSize(recvBufBytes);
            }
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
            socket.setEnabledProtocols(new String[]{"TLSv1.3"});
            socket.setSoTimeout(5_000);
            socket.startHandshake();

            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            StringBuilder req = new StringBuilder();
            req.append("GET /v1/discovery HTTP/1.1\r\n")
                    .append("Host: 127.0.0.1\r\n")
                    .append("Upgrade: websocket\r\n")
                    .append("Connection: Upgrade\r\n")
                    .append("Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n")
                    .append("Sec-WebSocket-Version: 13\r\n");
            if (identityHeader != null) {
                req.append("X-QuestDB-Identity: ").append(identityHeader).append("\r\n");
            }
            req.append("\r\n");
            out.write(req.toString().getBytes(StandardCharsets.US_ASCII));
            out.flush();

            int state = 0;
            StringBuilder hdr = new StringBuilder();
            while (state < 4) {
                int b = in.read();
                if (b < 0) {
                    throw new EOFException("unexpected EOF during upgrade");
                }
                hdr.append((char) b);
                if ((state == 0 && b == '\r')
                        || (state == 1 && b == '\n')
                        || (state == 2 && b == '\r')
                        || (state == 3 && b == '\n')) {
                    state++;
                } else {
                    state = (b == '\r') ? 1 : 0;
                }
            }
            if (!hdr.toString().startsWith("HTTP/1.1 101 ")) {
                throw new IOException("expected HTTP 101 upgrade response, got: " + hdr);
            }
            return new RawWatchConn(socket, in, out);
        } catch (Throwable t) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
            if (t instanceof IOException) {
                throw (IOException) t;
            }
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            if (t instanceof Error) {
                throw (Error) t;
            }
            throw new IOException(t);
        }
    }

    private static byte[] readExact(InputStream in, int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) {
                throw new EOFException("unexpected EOF after " + off + "/" + len + " bytes");
            }
            off += n;
        }
        return buf;
    }

    private static RawFrame readNextNonPongFrame(RawWatchConn conn) throws IOException {
        while (true) {
            RawFrame f = conn.readServerFrame();
            if (f.opcode != 0xA) {
                return f;
            }
        }
    }

    private static void performWatchUpgradeAndSubscribe(SSLSocket socket) throws IOException {
        OutputStream out = socket.getOutputStream();
        InputStream in = socket.getInputStream();
        String req = "GET /v1/discovery HTTP/1.1\r\n"
                + "Host: 127.0.0.1\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                + "Sec-WebSocket-Version: 13\r\n\r\n";
        out.write(req.getBytes(StandardCharsets.US_ASCII));
        out.flush();

        // Read until end of HTTP 101 response headers (\r\n\r\n).
        int state = 0;
        StringBuilder hdr = new StringBuilder();
        while (state < 4) {
            int b = in.read();
            Assert.assertTrue("unexpected EOF during upgrade", b >= 0);
            hdr.append((char) b);
            if ((state == 0 && b == '\r')
                    || (state == 1 && b == '\n')
                    || (state == 2 && b == '\r')
                    || (state == 3 && b == '\n')) {
                state++;
            } else {
                state = (b == '\r') ? 1 : 0;
            }
        }
        Assert.assertTrue("expected HTTP 101 upgrade response, got: " + hdr,
                hdr.toString().startsWith("HTTP/1.1 101 "));

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("authority_id", AUTH_ID);
        payload.put("cluster", "prod");
        payload.put("database_id", DB_ID);
        payload.put("resume_after", null);
        payload.put("storage_namespace", STORAGE_NS);

        Map<String, Object> env = new LinkedHashMap<>();
        env.put("format", StrictMc1Json.FORMAT_MC1);
        env.put("request_id", "req-stalled-watch-1");
        env.put("payload", payload);
        byte[] json = StrictMc1Json.encodeCanonical(env).getBytes(StandardCharsets.UTF_8);

        sendMaskedClientTextFrame(out, json);
    }

    private static DiscoveryServer replica(String nodeId, int port) {
        return new DiscoveryServer(
                nodeId,
                1L,
                1L,
                DiscoveryServerRole.REPLICA,
                "wss://127.0.0.1:" + port,
                "r1.internal",
                "eu-west-1a",
                true
        );
    }

    private static String sendHttpAndReadResponse(SSLSocket socket, String request) throws IOException {
        OutputStream out = socket.getOutputStream();
        InputStream in = socket.getInputStream();
        out.write(request.getBytes(StandardCharsets.US_ASCII));
        out.flush();

        int state = 0;
        ByteArrayOutputStream hdrBuf = new ByteArrayOutputStream(256);
        while (state < 4) {
            int b = in.read();
            if (b < 0) {
                throw new EOFException("unexpected EOF reading HTTP response headers");
            }
            hdrBuf.write(b);
            if ((state == 0 && b == '\r')
                    || (state == 1 && b == '\n')
                    || (state == 2 && b == '\r')
                    || (state == 3 && b == '\n')) {
                state++;
            } else {
                state = (b == '\r') ? 1 : 0;
            }
        }
        String headers = new String(hdrBuf.toByteArray(), StandardCharsets.US_ASCII);
        int contentLength = 0;
        for (String line : headers.split("\r\n")) {
            if (line.regionMatches(true, 0, "Content-Length:", 0, "Content-Length:".length())) {
                contentLength = Integer.parseInt(line.substring("Content-Length:".length()).trim());
            }
        }
        byte[] body = contentLength > 0 ? readExact(in, contentLength) : new byte[0];
        return headers + new String(body, StandardCharsets.UTF_8);
    }

    private static void sendMaskedClientTextFrame(OutputStream out, byte[] payload) throws IOException {
        out.write(buildMaskedClientFrame(0x1, payload));
        out.flush();
    }

    @FunctionalInterface
    private interface Check {
        boolean ok() throws Exception;
    }

    private static final class RawFrame {
        final int opcode;
        final byte[] payload;

        RawFrame(int opcode, byte[] payload) {
            this.opcode = opcode;
            this.payload = payload;
        }

        String text() {
            return new String(payload, StandardCharsets.UTF_8);
        }
    }

    private static final class RawWatchConn implements AutoCloseable {
        final InputStream in;
        final OutputStream out;
        final SSLSocket socket;

        RawWatchConn(SSLSocket socket, InputStream in, OutputStream out) {
            this.socket = socket;
            this.in = in;
            this.out = out;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        RawFrame readServerFrame() throws IOException {
            byte[] hdr = readExact(in, 2);
            int opcode = hdr[0] & 0x0F;
            long len = hdr[1] & 0x7F;
            if (len == 126) {
                byte[] ext = readExact(in, 2);
                len = ((ext[0] & 0xFF) << 8) | (ext[1] & 0xFF);
            } else if (len == 127) {
                byte[] ext = readExact(in, 8);
                len = 0L;
                for (int i = 0; i < 8; i++) {
                    len = (len << 8) | (ext[i] & 0xFFL);
                }
            }
            if (len < 0 || len > 16 * 1024 * 1024) {
                throw new IOException("unreasonable server frame length: " + len);
            }
            byte[] body = readExact(in, (int) len);
            return new RawFrame(opcode, body);
        }

        void sendLookupRequest() throws IOException {
            sendLookupRequest(AUTH_ID, "prod");
        }

        void sendLookupRequest(String authorityId, String cluster) throws IOException {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("authority_id", authorityId);
            payload.put("cluster", cluster);
            payload.put("database_id", DB_ID);
            payload.put("storage_namespace", STORAGE_NS);

            Map<String, Object> env = new LinkedHashMap<>();
            env.put("format", StrictMc1Json.FORMAT_MC1);
            env.put("request_id", "req-raw-lookup-1");
            env.put("payload", payload);
            byte[] json = StrictMc1Json.encodeCanonical(env).getBytes(StandardCharsets.UTF_8);
            sendMaskedClientTextFrame(out, json);
        }

        void sendWatchSubscribe() throws IOException {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("authority_id", AUTH_ID);
            payload.put("cluster", "prod");
            payload.put("database_id", DB_ID);
            payload.put("resume_after", null);
            payload.put("storage_namespace", STORAGE_NS);

            Map<String, Object> env = new LinkedHashMap<>();
            env.put("format", StrictMc1Json.FORMAT_MC1);
            env.put("request_id", "req-raw-watch-1");
            env.put("payload", payload);
            byte[] json = StrictMc1Json.encodeCanonical(env).getBytes(StandardCharsets.UTF_8);
            sendMaskedClientTextFrame(out, json);
        }

        void writeRaw(byte[] bytes) throws IOException {
            out.write(bytes);
            out.flush();
        }
    }
}
