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

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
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

                    c5.setAfterWatchSnapshotSendHook(session -> {
                        probeStates.add(Boolean.valueOf(session.isActive()));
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
                        } finally {
                            releaseHook.countDown();
                            c5.setAfterWatchSnapshotSendHook(null);
                            h1.close();
                            h2.close();
                        }
                    }
                    awaitTrue(() -> c5.activeWatchCount() == 0, 5_000L);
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

    private static void assertThrowsIse(List<String> failures, String expectedMethod, Runnable action) {
        try {
            action.run();
            failures.add(expectedMethod + " did not throw IllegalStateException");
        } catch (IllegalStateException e) {
            if (e.getMessage() == null || !e.getMessage().contains(expectedMethod)) {
                failures.add(expectedMethod + " threw unexpected message: " + e.getMessage());
            }
        } catch (Throwable t) {
            failures.add(expectedMethod + " threw " + t);
        }
    }

    private static void awaitTrue(Check cond, long timeoutMs) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (cond.ok()) {
                return;
            }
            Thread.sleep(20);
        }
        Assert.fail("condition not satisfied within " + timeoutMs + "ms");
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

    private static void sendMaskedClientTextFrame(OutputStream out, byte[] payload) throws IOException {
        byte[] mask = new byte[]{0x12, 0x34, 0x56, 0x78};
        int len = payload.length;
        int headerLen = (len <= 125 ? 2 : 4) + 4;
        byte[] frame = new byte[headerLen + len];
        frame[0] = (byte) 0x81;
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
        out.write(frame);
        out.flush();
    }

    @FunctionalInterface
    private interface Check {
        boolean ok() throws Exception;
    }
}
