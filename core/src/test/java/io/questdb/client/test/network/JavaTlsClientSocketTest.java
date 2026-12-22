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

package io.questdb.client.test.network;

import io.questdb.client.ClientTlsConfiguration;
import io.questdb.client.network.IOOperation;
import io.questdb.client.network.JavaTlsClientSocket;
import io.questdb.client.network.JavaTlsClientSocketFactory;
import io.questdb.client.network.Net;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.client.network.PlainSocket;
import io.questdb.client.network.Socket;
import io.questdb.client.network.SocketReadinessWaiter;
import io.questdb.client.network.TlsSessionInitFailedException;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Os;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.cutlass.qwp.websocket.TestTls;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.junit.Assert.assertEquals;

public class JavaTlsClientSocketTest {

    private static final byte[] CORRUPT_TLS_RECORD = {0x17, 0x03, 0x03, 0x00, 0x10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    private static final String TLS_BUFFER_SIZE_PROP = "questdb.experimental.tls.buffersize";

    @Test
    public void testRecvGrowsTlsOutputBufferAndDrainsRemainder() throws Exception {
        String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
        try {
            System.setProperty(TLS_BUFFER_SIZE_PROP, "8");
            TestUtils.assertMemoryLeak(() -> {
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    setField(socket, "sslEngine", new OverflowThenPayloadSslEngine("abcdef".getBytes()));
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    for (int i = 0; i < 6; i++) {
                        Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + i, (byte) ('0' + i));
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(6);

                    long out1 = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    long out2 = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int n1 = socket.recv(out1, 4);
                        assertEquals(4, n1);
                        assertBytes("abcd", out1, n1);

                        int n2 = socket.recv(out2, 4);
                        assertEquals(2, n2);
                        assertBytes("ef", out2, n2);

                        ByteBuffer unwrapOutputBuffer = getField(socket, "unwrapOutputBuffer");
                        assertEquals(0, unwrapOutputBuffer.position());
                    } finally {
                        Unsafe.free(out2, 4, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(out1, 4, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            if (previous == null) {
                System.clearProperty(TLS_BUFFER_SIZE_PROP);
            } else {
                System.setProperty(TLS_BUFFER_SIZE_PROP, previous);
            }
        }
    }

    @Test
    public void testRecvSpillsAndGrowsInternalBufferForOversizedRecord() throws Exception {
        String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
        try {
            System.setProperty(TLS_BUFFER_SIZE_PROP, "4");
            TestUtils.assertMemoryLeak(() -> {
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    setField(socket, "sslEngine", new RealisticOverflowSslEngine("012345".getBytes()));
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    for (int i = 0; i < 4; i++) {
                        Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + i, (byte) ('a' + i));
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(4);

                    long out1 = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    long out2 = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int n1 = socket.recv(out1, 4);
                        assertEquals(4, n1);
                        assertBytes("0123", out1, n1);

                        // Caller's 4-byte buffer forced a spill into the internal buffer; the internal
                        // buffer was 4 bytes too, so the spill path had to grow it (4 -> 8) before the
                        // SSLEngine could write the 6-byte payload.
                        ByteBuffer unwrapOutputBuffer = getField(socket, "unwrapOutputBuffer");
                        assertEquals(8, unwrapOutputBuffer.capacity());

                        int n2 = socket.recv(out2, 4);
                        assertEquals(2, n2);
                        assertBytes("45", out2, n2);
                    } finally {
                        Unsafe.free(out2, 4, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(out1, 4, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            if (previous == null) {
                System.clearProperty(TLS_BUFFER_SIZE_PROP);
            } else {
                System.setProperty(TLS_BUFFER_SIZE_PROP, previous);
            }
        }
    }

    @Test(timeout = 30_000)
    public void testRecvClearsSpillBufferOnUnwrapError() throws Exception {
        // Two records arrive together: the first ("abcdef") does not fit in the caller's 4-byte
        // buffer (spilling into unwrapOutputBuffer), and the second fails unwrap with SSLException.
        runTlsBurstTest(
                "tls-spill-unwrap-error-server",
                null,
                (engine, netOut) -> concat(
                        TestTls.wrapToBytes(engine, "abcdef".getBytes(StandardCharsets.US_ASCII), netOut),
                        CORRUPT_TLS_RECORD
                ),
                rawTls -> {
                    long out = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(-1, rawTls.recv(out, 4));
                        Assert.assertFalse("broken TLS socket must not report buffered spill bytes", rawTls.hasBufferedInput());
                        Assert.assertEquals(-1, rawTls.recv(out, 4));
                    } finally {
                        Unsafe.free(out, 4, MemoryTag.NATIVE_DEFAULT);
                    }
                }
        );
    }

    @Test(timeout = 30_000)
    public void testProbeTlsPeerClosedClearsBufferedPlaintextWhenBroken() throws Exception {
        // Record 1 unwraps plaintext into unwrapOutputBuffer; record 2 is a TLS 1.2 HelloRequest
        // (unsupported renegotiation), marking the session broken without SSLException.
        runTlsBurstTest(
                "tls-probe-broken-clears-plaintext-server",
                "TLSv1.2",
                (engine, netOut) -> concat(
                        TestTls.wrapToBytes(engine, "AB".getBytes(StandardCharsets.US_ASCII), netOut),
                        wrapServerHelloRequest(engine, netOut)
                ),
                rawTls -> {
                    Assert.assertTrue(rawTls.isPeerClosed());
                    Assert.assertFalse("broken TLS socket must not retain probed plaintext", rawTls.hasBufferedInput());
                    long out = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(-1, rawTls.recv(out, 4));
                    } finally {
                        Unsafe.free(out, 4, MemoryTag.NATIVE_DEFAULT);
                    }
                }
        );
    }

    @Test
    public void testRecvProcessesBufferedRecordAfterEmptyOkUnwrap() throws Exception {
        String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
        try {
            System.setProperty(TLS_BUFFER_SIZE_PROP, "32");
            TestUtils.assertMemoryLeak(() -> {
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    setField(socket, "sslEngine", new TicketThenDataSslEngine("DATA12".getBytes()));
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    // 12 bytes: first 6 simulate a post-handshake control record (e.g. TLS 1.3 NewSessionTicket)
                    // that consumes input but produces no plaintext, the next 6 bytes are a real data record.
                    for (int i = 0; i < 12; i++) {
                        Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + i, (byte) ('a' + i));
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(12);

                    long out = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int n = socket.recv(out, 16);
                        // recv must keep unwrapping after an OK-with-zero-output result and deliver the
                        // plaintext from the buffered data record.
                        assertEquals(6, n);
                        assertBytes("DATA12", out, n);
                    } finally {
                        Unsafe.free(out, 16, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            if (previous == null) {
                System.clearProperty(TLS_BUFFER_SIZE_PROP);
            } else {
                System.setProperty(TLS_BUFFER_SIZE_PROP, previous);
            }
        }
    }

    /**
     * Regression test for the TLS handshake busy-spin / unbounded handshake.
     * On a non-blocking socket, a peer that completes TCP but stalls before
     * sending its half of the handshake leaves the engine in NEED_UNWRAP with
     * the socket returning "would block" (recv == 0). The handshake must hand
     * control to the readiness waiter -- which in production parks on the event
     * loop bounded by the connect deadline -- instead of re-reading in a tight
     * loop. Here the waiter stands in for that deadline: it records the wait
     * and then throws, exactly as the bounded ioWait() does once the budget is
     * spent. The method-level timeout fails the test if the handshake ever
     * busy-spins past the waiter (i.e. if the deadline-aware wait is removed).
     */
    @Test(timeout = 30_000)
    public void testHandshakeWaitsForReadabilityInsteadOfBusySpinning() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (JavaTlsClientSocket socket = newSocket()) {
                invoke(socket, "prepareInternalBuffers");
                setField(socket, "sslEngine", new StallingUnwrapSslEngine());
                // Mark the session as TLS so try-with-resources close() frees the internal buffers
                // allocated above. Without this the socket stays STATE_EMPTY and close() returns early,
                // leaking the 3x256KB NATIVE_TLS_RSS buffers.
                setIntField(socket, "state", 2);

                Method runHandshake = JavaTlsClientSocket.class.getDeclaredMethod(
                        "runHandshake", SocketReadinessWaiter.class);
                runHandshake.setAccessible(true);

                AtomicInteger readWaits = new AtomicInteger();
                AtomicInteger writeWaits = new AtomicInteger();
                SocketReadinessWaiter waiter = op -> {
                    if (op == IOOperation.READ) {
                        readWaits.incrementAndGet();
                    } else {
                        writeWaits.incrementAndGet();
                    }
                    // Stand in for the connect deadline firing inside ioWait().
                    throw new DeadlineReached();
                };

                try {
                    runHandshake.invoke(socket, waiter);
                    Assert.fail("runHandshake must not complete the handshake against a stalled peer");
                } catch (InvocationTargetException e) {
                    Assert.assertTrue(
                            "handshake must surface the readiness waiter's deadline, was: " + e.getCause(),
                            e.getCause() instanceof DeadlineReached);
                }

                Assert.assertEquals(
                        "handshake must wait for the socket to become readable instead of busy-spinning",
                        1, readWaits.get());
                Assert.assertEquals(
                        "a NEED_UNWRAP stall must not trigger a write wait", 0, writeWaits.get());
            }
        });
    }

    /**
     * Happy-path guard for the refactor: when the engine makes progress (a
     * complete record is available, unwrap returns OK and the handshake
     * finishes), runHandshake must complete without ever parking on socket
     * readiness. The would-block waits only fire on recv/send == 0, so a
     * responsive peer never triggers them.
     */
    @Test(timeout = 30_000)
    public void testHandshakeCompletesWithoutWaitingWhenEngineMakesProgress() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (JavaTlsClientSocket socket = newSocket()) {
                invoke(socket, "prepareInternalBuffers");
                setField(socket, "sslEngine", new ProgressingUnwrapSslEngine());
                // Mark the session as TLS so try-with-resources close() frees the internal buffers
                // allocated above. Without this the socket stays STATE_EMPTY and close() returns early,
                // leaking the 3x256KB NATIVE_TLS_RSS buffers.
                setIntField(socket, "state", 2);

                Method runHandshake = JavaTlsClientSocket.class.getDeclaredMethod(
                        "runHandshake", SocketReadinessWaiter.class);
                runHandshake.setAccessible(true);

                AtomicInteger waits = new AtomicInteger();
                SocketReadinessWaiter waiter = op -> waits.incrementAndGet();

                runHandshake.invoke(socket, waiter); // must return normally (handshake finished)

                Assert.assertEquals(
                        "a handshake that makes progress must not wait on socket readiness",
                        0, waits.get());
            }
        });
    }

    /**
     * Regression guard for the NOT_HANDSHAKING loop exit. Per the JSSE
     * contract, {@code getHandshakeStatus()} never returns FINISHED -- once a
     * delegated task is the TERMINAL handshake step, the re-polled status is
     * NOT_HANDSHAKING. runHandshake must treat that as completion; without
     * the explicit NOT_HANDSHAKING exit clause the status matches no switch
     * case and the loop busy-spins forever with no deadline escape (this
     * method's timeout is the tripwire).
     */
    @Test(timeout = 30_000)
    public void testHandshakeExitsOnNotHandshakingAfterTerminalDelegatedTask() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (JavaTlsClientSocket socket = newSocket()) {
                invoke(socket, "prepareInternalBuffers");
                TerminalDelegatedTaskSslEngine engine = new TerminalDelegatedTaskSslEngine();
                setField(socket, "sslEngine", engine);
                // Mark the session as TLS so try-with-resources close() frees the internal buffers
                // allocated above. Without this the socket stays STATE_EMPTY and close() returns early,
                // leaking the 3x256KB NATIVE_TLS_RSS buffers.
                setIntField(socket, "state", 2);

                Method runHandshake = JavaTlsClientSocket.class.getDeclaredMethod(
                        "runHandshake", SocketReadinessWaiter.class);
                runHandshake.setAccessible(true);

                AtomicInteger waits = new AtomicInteger();
                SocketReadinessWaiter waiter = op -> waits.incrementAndGet();

                runHandshake.invoke(socket, waiter); // must return: NOT_HANDSHAKING == done

                Assert.assertEquals("the terminal delegated task must run exactly once",
                        1, engine.tasksRun.get());
                Assert.assertEquals(
                        "completion via NOT_HANDSHAKING must not park on socket readiness",
                        0, waits.get());
            }
        });
    }

    @Test(timeout = 30_000)
    public void testRecvCompactionPreservesOverlappingRemainder() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final int total = 6000;
            final int recordPlainLen = 600;
            final int drainStep = 13;
            final byte[] expected = new byte[total];
            for (int i = 0; i < total; i++) {
                expected[i] = (byte) ((i * 37 + 11) & 0xFF);
            }

            final CountDownLatch syncConsumed = new CountDownLatch(1);
            final CountDownLatch burstSent = new CountDownLatch(1);
            final AtomicInteger burstLen = new AtomicInteger();
            final CountDownLatch burstConsumed = new CountDownLatch(1);
            final CountDownLatch singleRecordSent = new CountDownLatch(1);
            final AtomicInteger singleRecordLen = new AtomicInteger();
            final CountDownLatch testDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        TestTls.runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        raw.getOutputStream().write(TestTls.wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                        // 1. Overlapping compaction in unwrapAndCompact() with remainder > 4096 bytes:
                        // coalesce 10 small TLS records (~6KB ciphertext) into one write.
                        ByteArrayOutputStream burst = new ByteArrayOutputStream();
                        for (int off = 0; off < total; off += recordPlainLen) {
                            byte[] slice = new byte[recordPlainLen];
                            System.arraycopy(expected, off, slice, 0, recordPlainLen);
                            burst.write(TestTls.wrapToBytes(engine, slice, netOut));
                        }
                        byte[] burstBytes = burst.toByteArray();
                        burstLen.set(burstBytes.length);
                        raw.getOutputStream().write(burstBytes);
                        raw.getOutputStream().flush();
                        burstSent.countDown();
                        Assert.assertTrue(burstConsumed.await(10, TimeUnit.SECONDS));

                        // 2. Overlapping compaction in drainUnwrapOutputBuffer() with remainder > 4096 bytes:
                        // send a single 6000-byte TLS record so a small caller buffer forces spilling it.
                        byte[] singleRecord = TestTls.wrapToBytes(engine, expected, netOut);
                        singleRecordLen.set(singleRecord.length);
                        raw.getOutputStream().write(singleRecord);
                        raw.getOutputStream().flush();
                        singleRecordSent.countDown();
                        testDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "tls-compaction-server");
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertEquals("!", new String(readExact(rawTls, 1), StandardCharsets.US_ASCII));
                    syncConsumed.countDown();

                    Assert.assertTrue(burstSent.await(10, TimeUnit.SECONDS));
                    awaitReadableBytes(rawTls.getFd(), burstLen.get());
                    Assert.assertArrayEquals("unwrapInputBuffer compaction mismatch", expected, readExact(rawTls, total));
                    burstConsumed.countDown();

                    Assert.assertTrue(singleRecordSent.await(10, TimeUnit.SECONDS));
                    awaitReadableBytes(rawTls.getFd(), singleRecordLen.get());
                    long out = Unsafe.malloc(drainStep, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int offset = 0;
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        while (offset < total) {
                            int n = rawTls.recv(out, drainStep);
                            Assert.assertTrue("unexpected disconnect at offset " + offset, n >= 0);
                            if (n == 0) {
                                if (System.nanoTime() > deadline) {
                                    Assert.fail("timed out draining spilled plaintext at offset " + offset);
                                }
                                Os.sleep(2);
                                continue;
                            }
                            for (int i = 0; i < n; i++) {
                                Assert.assertEquals("unwrapOutputBuffer byte mismatch at " + (offset + i), expected[offset + i], Unsafe.getUnsafe().getByte(out + i));
                            }
                            offset += n;
                        }
                        Assert.assertEquals(total, offset);
                    } finally {
                        Unsafe.free(out, drainStep, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    syncConsumed.countDown();
                    burstConsumed.countDown();
                    testDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("TLS compaction server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testStartTlsSessionRetainsCoalescedPostHandshakeBytes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final String earlyPayload = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            final CountDownLatch clientDone = new CountDownLatch(1);
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                final int port = server.getLocalPort();
                Thread serverThread = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        // Pin TLSv1.2 so Server Finished is the final handshake flight and
                        // earlyPayload is coalesced into the same TCP write. Under TLSv1.3,
                        // client startTlsSession() returns after Client Finished before the
                        // server sends earlyPayload, so the handshake buffer never holds it.
                        engine.setEnabledProtocols(new String[]{"TLSv1.2"});
                        ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        TestTls.runServerHandshake(
                                engine,
                                raw.getInputStream(),
                                raw.getOutputStream(),
                                netIn,
                                appIn,
                                netOut,
                                earlyPayload.getBytes(StandardCharsets.US_ASCII)
                        );
                        clientDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable t) {
                        serverError.compareAndSet(null, t);
                    }
                }, "tls-coalesced-server");
                serverThread.setDaemon(true);
                serverThread.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertTrue(
                            "coalesced post-handshake bytes must remain buffered after startTlsSession",
                            rawTls.hasBufferedInput()
                    );
                    byte[] received = readExact(rawTls, earlyPayload.length());
                    Assert.assertEquals(earlyPayload, new String(received, StandardCharsets.US_ASCII));
                } finally {
                    clientDone.countDown();
                    server.close();
                    serverThread.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testStartTlsSessionFailureFreesInternalBuffers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1. Handshake failure (peer closes immediately): startTlsSession must free all internal buffers
            // before returning even if the caller does not close the socket yet.
            NetworkFacade eofFacade = new NetworkFacadeImpl() {
                @Override
                public int close(int fd) {
                    return 0;
                }

                @Override
                public int recvRaw(int fd, long buffer, int bufferLen) {
                    return -1;
                }

                @Override
                public int sendRaw(int fd, long buffer, int bufferLen) {
                    return bufferLen;
                }
            };
            long tlsMemBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS);
            Socket socket = JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(
                    eofFacade,
                    LoggerFactory.getLogger(JavaTlsClientSocketTest.class)
            );
            try {
                socket.of(0);
                try {
                    socket.startTlsSession("localhost", op -> {
                    });
                    Assert.fail("expected TlsSessionInitFailedException");
                } catch (TlsSessionInitFailedException ignored) {
                }
                Assert.assertEquals(
                        "failed handshake must release TLS buffers immediately",
                        tlsMemBefore,
                        Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TLS_RSS)
                );
            } finally {
                socket.close();
            }

            String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
            try {
                System.setProperty(TLS_BUFFER_SIZE_PROP, "-1");
                try (Socket badSize = JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(
                        eofFacade,
                        LoggerFactory.getLogger(JavaTlsClientSocketTest.class)
                )) {
                    badSize.of(0);
                    try {
                        badSize.startTlsSession("localhost", op -> {
                        });
                        Assert.fail("expected IllegalArgumentException");
                    } catch (IllegalArgumentException ignored) {
                    }
                }
            } finally {
                restoreProp(TLS_BUFFER_SIZE_PROP, previous);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testRecvDoesNotSpinOnUnsupportedRenegotiation() throws Exception {
        // App data ("AB"), followed by TLS 1.2 HelloRequest (transitions client SSLEngine to
        // NEED_WRAP), followed by trailing bytes so the next unwrap() hits JSSE's OK 0/0 signal.
        runTlsBurstTest(
                "tls12-reneg-server",
                "TLSv1.2",
                (engine, netOut) -> concat(
                        TestTls.wrapToBytes(engine, "AB".getBytes(StandardCharsets.US_ASCII), netOut),
                        wrapServerHelloRequest(engine, netOut),
                        new byte[]{0x17, 0x03, 0x03, 0x00, 0x01, 0x00}
                ),
                rawTls -> {
                    long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                    try {
                        // First recv returns already-unwrapped "AB" and marks the session broken.
                        Assert.assertEquals(2, rawTls.recv(buf, 16));
                        assertBytes("AB", buf, 2);
                        // Subsequent recv and send immediately return -1 on the broken session.
                        Assert.assertEquals(-1, rawTls.recv(buf, 16));
                        Assert.assertEquals(-1, rawTls.send(buf, 4));
                    } finally {
                        Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
                    }
                }
        );
    }

    @Test(timeout = 30_000)
    public void testCloseDoesNotSpinOnZeroSend() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // sendRaw returning 0 (EWOULDBLOCK) while flushing close_notify must not spin forever
            // and must still close the delegate and release all internal buffers.
            final AtomicBoolean blockSends = new AtomicBoolean();
            final AtomicInteger blockedSendAttempts = new AtomicInteger();
            final AtomicBoolean delegateClosed = new AtomicBoolean();
            final NetworkFacade facade = new NetworkFacadeImpl() {
                @Override
                public int close(int fd) {
                    delegateClosed.set(true);
                    return super.close(fd);
                }

                @Override
                public int sendRaw(int fd, long buffer, int bufferLen) {
                    if (blockSends.get()) {
                        blockedSendAttempts.incrementAndGet();
                        return 0;
                    }
                    return super.sendRaw(fd, buffer, bufferLen);
                }
            };

            final CountDownLatch serverHandshakeDone = new CountDownLatch(1);
            final CountDownLatch clientDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = TestTls.serverSocketFactory().createServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (javax.net.ssl.SSLSocket raw = (javax.net.ssl.SSLSocket) server.accept()) {
                        raw.startHandshake();
                        serverHandshakeDone.countDown();
                        clientDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "tls-close-zero-send-server");
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, facade)) {
                    Assert.assertTrue(serverHandshakeDone.await(10, TimeUnit.SECONDS));
                    blockSends.set(true);
                    rawTls.close();
                    Assert.assertEquals("close() must break after one 0-byte send attempt", 1, blockedSendAttempts.get());
                    Assert.assertTrue(delegateClosed.get());
                    Assert.assertTrue(rawTls.isClosed());
                } finally {
                    clientDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("TLS server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testPlainSocketIsPeerClosed() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket ss = new ServerSocket()) {
                ss.setReuseAddress(true);
                ss.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = ss.getLocalPort();
                int fd = Net.socketTcp(true);
                long addrInfo = Net.getAddrInfo("127.0.0.1", port);
                try {
                    Assert.assertEquals(0, Net.connectAddrInfoTimeout(fd, addrInfo, 5_000));
                } finally {
                    Net.freeAddrInfo(addrInfo);
                }
                try (java.net.Socket accepted = ss.accept();
                     PlainSocket plain = new PlainSocket(NetworkFacadeImpl.INSTANCE, LoggerFactory.getLogger(JavaTlsClientSocketTest.class))) {
                    plain.of(fd);
                    Assert.assertFalse("live plain socket must report not closed", plain.isPeerClosed());
                    long mallocsAfterFirstProbe = Unsafe.getMallocCount();
                    long freesAfterFirstProbe = Unsafe.getFreeCount();
                    Assert.assertFalse("repeated probe must report not closed", plain.isPeerClosed());
                    Assert.assertEquals("repeated isPeerClosed() must reuse scratch buffer", mallocsAfterFirstProbe, Unsafe.getMallocCount());
                    Assert.assertEquals("repeated isPeerClosed() must not free scratch buffer", freesAfterFirstProbe, Unsafe.getFreeCount());
                    accepted.close();
                    awaitPeerClosed(plain);
                    Assert.assertTrue("peer FIN must be detected", plain.isPeerClosed());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testIsPeerClosedDetectsCloseNotifyWithoutTcpFin() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final CountDownLatch sendCloseNotify = new CountDownLatch(1);
            final CountDownLatch closeNotifySent = new CountDownLatch(1);
            final CountDownLatch testDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        TestTls.runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        Assert.assertTrue(sendCloseNotify.await(10, TimeUnit.SECONDS));
                        raw.getOutputStream().write(TestTls.wrapCloseNotify(engine, netOut));
                        raw.getOutputStream().flush();
                        closeNotifySent.countDown();
                        testDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, "tls-close-notify-server");
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertFalse("live idle TLS socket must report not closed", rawTls.isPeerClosed());
                    sendCloseNotify.countDown();
                    Assert.assertTrue(closeNotifySent.await(10, TimeUnit.SECONDS));
                    awaitPeerClosed(rawTls);
                    Assert.assertTrue("TLS close_notify without TCP FIN must be detected", rawTls.isPeerClosed());
                } finally {
                    testDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (serverError.get() != null) {
                    throw new AssertionError("close_notify server failed", serverError.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testIsPeerClosedPreservesTls13KeyUpdate() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final CountDownLatch kuSyncConsumed = new CountDownLatch(1);
            final CountDownLatch keyUpdateSent = new CountDownLatch(1);
            final AtomicInteger kuLen = new AtomicInteger();
            final CountDownLatch sendReply = new CountDownLatch(1);
            final AtomicReference<Throwable> kuError = new AtomicReference<>();
            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        engine.setEnabledProtocols(new String[]{"TLSv1.3"});
                        ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        TestTls.runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        // Sync barrier so any post-handshake NewSessionTicket is consumed before KeyUpdate.
                        raw.getOutputStream().write(TestTls.wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(kuSyncConsumed.await(10, TimeUnit.SECONDS));

                        engine.beginHandshake();
                        netOut.clear();
                        engine.wrap(ByteBuffer.allocate(0), netOut);
                        netOut.flip();
                        byte[] kuBytes = new byte[netOut.remaining()];
                        netOut.get(kuBytes);
                        kuLen.set(kuBytes.length);
                        raw.getOutputStream().write(kuBytes);
                        raw.getOutputStream().flush();
                        keyUpdateSent.countDown();

                        Assert.assertTrue(sendReply.await(10, TimeUnit.SECONDS));
                        raw.getOutputStream().write(TestTls.wrapToBytes(engine, "AFTER_KU".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                    } catch (Throwable th) {
                        kuError.compareAndSet(null, th);
                    }
                }, "tls13-keyupdate-server");
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertEquals("!", new String(readExact(rawTls, 1), StandardCharsets.US_ASCII));
                    kuSyncConsumed.countDown();
                    Assert.assertTrue(keyUpdateSent.await(10, TimeUnit.SECONDS));
                    awaitReadableBytes(rawTls.getFd(), kuLen.get());
                    Assert.assertFalse("TLS 1.3 KeyUpdate must keep connection alive", rawTls.isPeerClosed());
                    Assert.assertFalse("KeyUpdate must not leave plaintext buffered", rawTls.hasBufferedInput());
                    sendReply.countDown();
                    byte[] received = readExact(rawTls, 8);
                    Assert.assertEquals("AFTER_KU", new String(received, StandardCharsets.US_ASCII));
                } finally {
                    kuSyncConsumed.countDown();
                    sendReply.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (kuError.get() != null) {
                    throw new AssertionError("TLS 1.3 KeyUpdate server failed", kuError.get());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testIsPeerClosedDetectsCorruptRecord() throws Exception {
        runTlsBurstTest(
                "tls-corrupt-record-server",
                null,
                (engine, netOut) -> CORRUPT_TLS_RECORD,
                rawTls -> {
                    Assert.assertTrue("corrupt TLS record must be reported as closed", rawTls.isPeerClosed());
                    long out = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals("subsequent recv on broken TLS session must return -1", -1, rawTls.recv(out, 16));
                    } finally {
                        Unsafe.free(out, 16, MemoryTag.NATIVE_DEFAULT);
                    }
                }
        );
    }

    @Test(timeout = 30_000)
    public void testRecvAndSendReturnMinusOneWhenNotInTlsState() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try {
                NetworkFacade closeOnlyFacade = new NetworkFacadeImpl() {
                    @Override
                    public int close(int fd) {
                        return 0;
                    }
                };
                try (Socket socket = JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(
                        closeOnlyFacade,
                        LoggerFactory.getLogger(JavaTlsClientSocketTest.class)
                )) {
                    Assert.assertEquals(-1, socket.recv(buf, 16));
                    Assert.assertEquals(-1, socket.send(buf, 16));

                    socket.of(42);
                    Assert.assertEquals(-1, socket.recv(buf, 16));
                    Assert.assertEquals(-1, socket.send(buf, 16));
                }

                final CountDownLatch clientDone = new CountDownLatch(1);
                final AtomicReference<Throwable> serverError = new AtomicReference<>();
                try (ServerSocket server = TestTls.serverSocketFactory().createServerSocket()) {
                    server.setReuseAddress(true);
                    server.bind(new InetSocketAddress("127.0.0.1", 0));
                    int port = server.getLocalPort();
                    Thread t = new Thread(() -> {
                        try (javax.net.ssl.SSLSocket raw = (javax.net.ssl.SSLSocket) server.accept()) {
                            raw.startHandshake();
                            clientDone.await(10, TimeUnit.SECONDS);
                        } catch (Throwable th) {
                            serverError.compareAndSet(null, th);
                        }
                    }, "tls-closed-recv-send-server");
                    t.setDaemon(true);
                    t.start();

                    try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                        rawTls.close();
                        Assert.assertEquals(-1, rawTls.recv(buf, 16));
                        Assert.assertEquals(-1, rawTls.send(buf, 16));
                    } finally {
                        clientDone.countDown();
                        server.close();
                        t.join(5_000);
                    }
                    if (serverError.get() != null) {
                        throw new AssertionError("TLS server failed", serverError.get());
                    }
                }
            } finally {
                Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void awaitPeerClosed(Socket socket) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!socket.isPeerClosed()) {
            if (System.nanoTime() > deadline) {
                Assert.fail("timed out waiting for isPeerClosed() == true");
            }
            Os.sleep(5);
        }
    }

    private static void awaitReadableBytes(int fd, int minBytes) {
        long buf = Unsafe.malloc(minBytes, MemoryTag.NATIVE_DEFAULT);
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (Net.peek(fd, buf, minBytes) < minBytes) {
                if (System.nanoTime() > deadline) {
                    Assert.fail("timed out waiting for " + minBytes + " peer bytes");
                }
                Os.sleep(2);
            }
        } finally {
            Unsafe.free(buf, minBytes, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static Socket connectRawTlsSocket(int port, NetworkFacade nf) throws TlsSessionInitFailedException {
        int fd = nf.socketTcp(true);
        Assert.assertTrue(fd >= 0);
        long addrInfo = nf.getAddrInfo("127.0.0.1", port);
        Assert.assertNotEquals(-1L, addrInfo);
        try {
            Assert.assertEquals(0, nf.connectAddrInfoTimeout(fd, addrInfo, 5_000));
        } finally {
            nf.freeAddrInfo(addrInfo);
        }
        Socket socket = JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(
                nf,
                LoggerFactory.getLogger(JavaTlsClientSocketTest.class)
        );
        socket.of(fd);
        socket.startTlsSession("localhost", op -> Os.sleep(1));
        return socket;
    }

    private static byte[] readExact(Socket socket, int expectedLen) {
        long buf = Unsafe.malloc(expectedLen, MemoryTag.NATIVE_DEFAULT);
        try {
            int offset = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (offset < expectedLen) {
                int n = socket.recv(buf + offset, expectedLen - offset);
                Assert.assertTrue("unexpected disconnect [n=" + n + ", offset=" + offset + ']', n >= 0);
                if (n == 0) {
                    if (System.nanoTime() > deadline) {
                        Assert.fail("timed out reading " + expectedLen + " bytes, got " + offset);
                    }
                    Os.sleep(2);
                } else {
                    offset += n;
                }
            }
            byte[] out = new byte[expectedLen];
            for (int i = 0; i < expectedLen; i++) {
                out[i] = Unsafe.getUnsafe().getByte(buf + i);
            }
            return out;
        } finally {
            Unsafe.free(buf, expectedLen, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static void runTlsBurstTest(
            String threadName,
            String protocol,
            TlsBurstBuilder burstBuilder,
            SocketAssertion clientAssertion
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final CountDownLatch syncConsumed = new CountDownLatch(1);
            final CountDownLatch burstSent = new CountDownLatch(1);
            final AtomicInteger burstLen = new AtomicInteger();
            final CountDownLatch testDone = new CountDownLatch(1);
            final AtomicReference<Throwable> serverError = new AtomicReference<>();

            try (ServerSocket server = new ServerSocket()) {
                server.setReuseAddress(true);
                server.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = server.getLocalPort();
                Thread t = new Thread(() -> {
                    try (java.net.Socket raw = server.accept()) {
                        SSLEngine engine = serverSsl.createSSLEngine();
                        engine.setUseClientMode(false);
                        if (protocol != null) {
                            engine.setEnabledProtocols(new String[]{protocol});
                        }
                        ByteBuffer netIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer appIn = ByteBuffer.allocate(32 * 1024);
                        ByteBuffer netOut = ByteBuffer.allocate(64 * 1024);
                        TestTls.runServerHandshake(engine, raw.getInputStream(), raw.getOutputStream(), netIn, appIn, netOut);
                        // Sync barrier so any post-handshake record (e.g. NewSessionTicket) is drained first.
                        raw.getOutputStream().write(TestTls.wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                        byte[] burst = burstBuilder.build(engine, netOut);
                        burstLen.set(burst.length);
                        raw.getOutputStream().write(burst);
                        raw.getOutputStream().flush();
                        burstSent.countDown();
                        testDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        serverError.compareAndSet(null, th);
                    }
                }, threadName);
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertEquals("!", new String(readExact(rawTls, 1), StandardCharsets.US_ASCII));
                    syncConsumed.countDown();
                    Assert.assertTrue(burstSent.await(10, TimeUnit.SECONDS));
                    awaitReadableBytes(rawTls.getFd(), burstLen.get());
                    clientAssertion.accept(rawTls);
                } finally {
                    syncConsumed.countDown();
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

    @FunctionalInterface
    private interface SocketAssertion {
        void accept(Socket socket);
    }

    @FunctionalInterface
    private interface TlsBurstBuilder {
        byte[] build(SSLEngine engine, ByteBuffer netOut) throws Exception;
    }

    private static byte[] wrapServerHelloRequest(SSLEngine engine, ByteBuffer netOut) throws Exception {
        engine.beginHandshake();
        netOut.clear();
        engine.wrap(ByteBuffer.allocate(0), netOut);
        netOut.flip();
        byte[] out = new byte[netOut.remaining()];
        netOut.get(out);
        Assert.assertTrue("expected non-empty HelloRequest", out.length > 0);
        return out;
    }

    private static void restoreProp(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    private static void assertBytes(String expected, long ptr, int len) {
        Assert.assertEquals(expected.length(), len);
        for (int i = 0; i < len; i++) {
            assertEquals((byte) expected.charAt(i), Unsafe.getUnsafe().getByte(ptr + i));
        }
    }

    private static void invoke(Object obj, String methodName) throws Exception {
        Method method = obj.getClass().getDeclaredMethod(methodName);
        method.setAccessible(true);
        method.invoke(obj);
    }

    private static JavaTlsClientSocket newSocket() throws Exception {
        java.lang.reflect.Constructor<JavaTlsClientSocket> constructor = JavaTlsClientSocket.class.getDeclaredConstructor(
                NetworkFacade.class,
                org.slf4j.Logger.class,
                ClientTlsConfiguration.class
        );
        constructor.setAccessible(true);
        return constructor.newInstance(
                new NoOpNetworkFacade(),
                LoggerFactory.getLogger(JavaTlsClientSocketTest.class),
                ClientTlsConfiguration.INSECURE_NO_VALIDATION
        );
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object obj, String fieldName) throws Exception {
        Field field = obj.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(obj);
    }

    private static long getLongField(Object obj, String fieldName) throws Exception {
        Field field = obj.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.getLong(obj);
    }

    private static void setField(Object obj, String fieldName, Object value) throws Exception {
        Field field = obj.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(obj, value);
    }

    private static void setIntField(Object obj, String fieldName, int value) throws Exception {
        Field field = obj.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.setInt(obj, value);
    }

    private static final class NoOpNetworkFacade extends NetworkFacadeImpl {
        @Override
        public int recvRaw(int fd, long buffer, int bufferLen) {
            return 0;
        }

        @Override
        public int sendRaw(int fd, long buffer, int bufferLen) {
            return 0;
        }
    }

    private static final class OverflowThenPayloadSslEngine extends StubSslEngine {
        private final byte[] payload;
        private int unwrapCalls;

        private OverflowThenPayloadSslEngine(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            if (length == 0) {
                throw new IllegalArgumentException("no destination buffers");
            }
            unwrapCalls++;
            ByteBuffer dst = dsts[offset];
            if (unwrapCalls == 1) {
                return new SSLEngineResult(
                        SSLEngineResult.Status.BUFFER_OVERFLOW,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        0,
                        0
                );
            }
            if (unwrapCalls > 2) {
                throw new IllegalStateException("unexpected extra unwrap call");
            }
            if (dst.remaining() < payload.length) {
                throw new IllegalStateException("destination should have been grown");
            }
            for (byte b : payload) {
                dst.put(b);
            }
            src.position(src.position() + payload.length);
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    payload.length,
                    payload.length
            );
        }
    }

    private static final class RealisticOverflowSslEngine extends StubSslEngine {
        private final byte[] payload;
        private boolean payloadWritten;

        private RealisticOverflowSslEngine(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            ByteBuffer dst = dsts[offset];
            if (dst.remaining() < payload.length) {
                return new SSLEngineResult(
                        SSLEngineResult.Status.BUFFER_OVERFLOW,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        0,
                        0
                );
            }
            if (payloadWritten) {
                throw new IllegalStateException("payload already written");
            }
            int consumed = src.remaining();
            src.position(src.position() + consumed);
            payloadWritten = true;
            for (byte b : payload) {
                dst.put(b);
            }
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    consumed,
                    payload.length
            );
        }
    }

    private static final class DeadlineReached extends RuntimeException {
    }

    private static final class ProgressingUnwrapSslEngine extends StubSslEngine {
        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return SSLEngineResult.HandshakeStatus.NEED_UNWRAP;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            // A complete record was available: consume it and finish the
            // handshake, so the loop exits without waiting.
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.FINISHED,
                    0,
                    0
            );
        }
    }

    private static final class StallingUnwrapSslEngine extends StubSslEngine {
        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return SSLEngineResult.HandshakeStatus.NEED_UNWRAP;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            // No complete TLS record buffered yet: ask for more bytes from the
            // socket. The stalled peer never sends them, so the handshake must
            // wait on readability rather than spin.
            return new SSLEngineResult(
                    SSLEngineResult.Status.BUFFER_UNDERFLOW,
                    SSLEngineResult.HandshakeStatus.NEED_UNWRAP,
                    0,
                    0
            );
        }
    }

    /**
     * Models the JSSE terminal-delegated-task shape: NEED_TASK until the
     * handed-out task has run, then NOT_HANDSHAKING (never FINISHED --
     * getHandshakeStatus() cannot return it per the JSSE contract).
     */
    private static final class TerminalDelegatedTaskSslEngine extends StubSslEngine {
        final AtomicInteger tasksRun = new AtomicInteger();
        private boolean taskHandedOut;

        @Override
        public Runnable getDelegatedTask() {
            if (taskHandedOut) {
                return null;
            }
            taskHandedOut = true;
            return tasksRun::incrementAndGet;
        }

        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return tasksRun.get() == 0
                    ? SSLEngineResult.HandshakeStatus.NEED_TASK
                    : SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            throw new IllegalStateException(
                    "NEED_TASK -> NOT_HANDSHAKING completion must not unwrap");
        }
    }

    private static abstract class StubSslEngine extends SSLEngine {
        @Override
        public void beginHandshake() {
        }

        @Override
        public void closeInbound() {
        }

        @Override
        public void closeOutbound() {
        }

        @Override
        public String getApplicationProtocol() {
            return null;
        }

        @Override
        public Runnable getDelegatedTask() {
            return null;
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
        public boolean getEnableSessionCreation() {
            return false;
        }

        @Override
        public String getHandshakeApplicationProtocol() {
            return null;
        }

        @Override
        public BiFunction<SSLEngine, List<String>, String> getHandshakeApplicationProtocolSelector() {
            return null;
        }

        @Override
        public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
            return SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING;
        }

        @Override
        public boolean getNeedClientAuth() {
            return false;
        }

        @Override
        public SSLParameters getSSLParameters() {
            return new SSLParameters();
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
        public boolean isInboundDone() {
            return false;
        }

        @Override
        public boolean isOutboundDone() {
            return false;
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
        public void setHandshakeApplicationProtocolSelector(BiFunction<SSLEngine, List<String>, String> selector) {
        }

        @Override
        public void setNeedClientAuth(boolean need) {
        }

        @Override
        public void setSSLParameters(SSLParameters params) {
        }

        @Override
        public void setUseClientMode(boolean mode) {
        }

        @Override
        public void setWantClientAuth(boolean want) {
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) {
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    0
            );
        }
    }

    private static final class TicketThenDataSslEngine extends StubSslEngine {
        private final byte[] payload;
        private int unwrapCalls;

        private TicketThenDataSslEngine(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            unwrapCalls++;
            if (unwrapCalls == 1) {
                // Simulate a post-handshake control record (e.g. NewSessionTicket): consume input,
                // produce no plaintext.
                src.position(src.position() + 6);
                return new SSLEngineResult(
                        SSLEngineResult.Status.OK,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        6,
                        0
                );
            }
            if (unwrapCalls > 2) {
                throw new IllegalStateException("unexpected extra unwrap call");
            }
            ByteBuffer dst = dsts[offset];
            for (byte b : payload) {
                dst.put(b);
            }
            src.position(src.position() + payload.length);
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    payload.length,
                    payload.length
            );
        }
    }
}
