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
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.junit.Assert.assertEquals;

public class JavaTlsClientSocketTest {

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

    @Test
    public void testRecvClearsSpillBufferOnUnwrapError() throws Exception {
        String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
        try {
            System.setProperty(TLS_BUFFER_SIZE_PROP, "16");
            TestUtils.assertMemoryLeak(() -> {
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    // Two records arrive together: the first does not fit in the caller's 4-byte
                    // buffer (spilling 6 bytes into unwrapOutputBuffer), and the second fails unwrap.
                    byte[] record1 = "abcdef".getBytes(StandardCharsets.US_ASCII);
                    setField(socket, "sslEngine", new StubSslEngine() {
                        private boolean producedFirst;

                        @Override
                        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) throws SSLException {
                            ByteBuffer dst = dsts[offset];
                            if (!producedFirst) {
                                if (dst.remaining() < record1.length) {
                                    return new SSLEngineResult(
                                            SSLEngineResult.Status.BUFFER_OVERFLOW,
                                            SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                                            0,
                                            0
                                    );
                                }
                                producedFirst = true;
                                src.position(src.position() + 4);
                                dst.put(record1);
                                return new SSLEngineResult(
                                        SSLEngineResult.Status.OK,
                                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                                        4,
                                        record1.length
                                );
                            }
                            throw new SSLException("corrupt second record");
                        }
                    });
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    for (int i = 0; i < 8; i++) {
                        Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + i, (byte) i);
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(8);

                    long out = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals(-1, socket.recv(out, 4));
                        Assert.assertFalse("broken TLS socket must not report buffered spill bytes", socket.hasBufferedInput());
                        Assert.assertEquals(-1, socket.recv(out, 4));
                    } finally {
                        Unsafe.free(out, 4, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            restoreProp(TLS_BUFFER_SIZE_PROP, previous);
        }
    }

    @Test
    public void testProbeTlsPeerClosedClearsBufferedPlaintextWhenBroken() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            NetworkFacade openFacade = new NetworkFacadeImpl() {
                @Override
                public int close(int fd) {
                    return 0;
                }

                @Override
                public int recvRaw(int fd, long buffer, int bufferLen) {
                    return 0;
                }

                @Override
                public boolean testConnection(int fd, long buffer, int bufferSize) {
                    return false;
                }
            };
            try (JavaTlsClientSocket socket = newSocket(openFacade)) {
                socket.of(42);
                invoke(socket, "prepareInternalBuffers");
                // Record 1 unwraps plaintext into unwrapOutputBuffer; record 2 signals unsupported
                // renegotiation (NEED_WRAP with 0/0), marking the TLS session broken without SSLException.
                setField(socket, "sslEngine", new ZeroProgressOkSslEngine("AB".getBytes(StandardCharsets.US_ASCII)));
                setIntField(socket, "state", 2);

                ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                Unsafe.getUnsafe().putByte(unwrapInputBufferPtr, (byte) 0x17);
                Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + 1, (byte) 0x16);
                unwrapInputBuffer.position(0);
                unwrapInputBuffer.limit(2);

                Assert.assertTrue(socket.isPeerClosed());
                Assert.assertFalse("broken TLS socket must not retain probed plaintext", socket.hasBufferedInput());
                long out = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(-1, socket.recv(out, 4));
                } finally {
                    Unsafe.free(out, 4, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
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

    @Test
    public void testResetBufferToPointerDoesNotCorruptAdjacentBufferFields() throws Exception {
        Method reset = JavaTlsClientSocket.class.getDeclaredMethod("resetBufferToPointer", ByteBuffer.class, long.class, int.class);
        reset.setAccessible(true);

        long addressOffset = Unsafe.getUnsafe().objectFieldOffset(Buffer.class.getDeclaredField("address"));
        long markOffset = Unsafe.getUnsafe().objectFieldOffset(Buffer.class.getDeclaredField("mark"));
        long positionOffset = Unsafe.getUnsafe().objectFieldOffset(Buffer.class.getDeclaredField("position"));
        long limitOffset = Unsafe.getUnsafe().objectFieldOffset(Buffer.class.getDeclaredField("limit"));
        long capacityOffset = Unsafe.getUnsafe().objectFieldOffset(Buffer.class.getDeclaredField("capacity"));

        ByteBuffer buf = ByteBuffer.allocateDirect(64);
        long mem = Unsafe.malloc(128, MemoryTag.NATIVE_DEFAULT);
        try {
            // Seed non-zero sentinels in the 4-byte slots immediately after `limit` and `capacity`
            // (skipping fields that resetBufferToPointer itself writes). If `putInt` is reverted to
            // `putLong` on little-endian JVMs, the upper 4 zero bytes overwrite the adjacent slot
            // (e.g. ByteBuffer.offset on JDK 8 or Buffer.segment on JDK 25).
            List<AdjacentSlotGuard> guards = new ArrayList<>();
            for (long tailOffset : new long[]{limitOffset + 4, capacityOffset + 4}) {
                if (tailOffset == limitOffset
                        || tailOffset == capacityOffset
                        || tailOffset == positionOffset
                        || tailOffset == markOffset
                        || (tailOffset >= addressOffset && tailOffset < addressOffset + 8)) {
                    continue;
                }
                guards.add(AdjacentSlotGuard.install(buf, tailOffset));
            }
            Assert.assertFalse("expected at least one guarded slot adjacent to limit/capacity", guards.isEmpty());

            try {
                buf.position(12);
                buf.mark();
                buf.position(24);
                reset.invoke(null, buf, mem, 128);
                Assert.assertEquals(0, buf.position());
                Assert.assertEquals(128, buf.limit());
                Assert.assertEquals(128, buf.capacity());
                Assert.assertEquals(mem, Unsafe.getUnsafe().getLong(buf, addressOffset));
                Assert.assertEquals(-1, Unsafe.getUnsafe().getInt(buf, markOffset));
                for (AdjacentSlotGuard guard : guards) {
                    guard.assertIntact(buf);
                }

                buf.position(0);
                buf.mark();
                reset.invoke(null, buf, mem, 0x0001_0000);
                Assert.assertEquals(0, buf.position());
                Assert.assertEquals(0x0001_0000, buf.limit());
                Assert.assertEquals(0x0001_0000, buf.capacity());
                Assert.assertEquals(mem, Unsafe.getUnsafe().getLong(buf, addressOffset));
                Assert.assertEquals(0, Unsafe.getUnsafe().getInt(buf, markOffset));
                for (AdjacentSlotGuard guard : guards) {
                    guard.assertIntact(buf);
                }
            } finally {
                for (AdjacentSlotGuard guard : guards) {
                    guard.restore(buf);
                }
            }

            reset.invoke(null, buf, mem, 128);
            buf.put(0, (byte) 0x5A);
            Assert.assertEquals((byte) 0x5A, Unsafe.getUnsafe().getByte(mem));
        } finally {
            reset.invoke(null, buf, 0L, 0);
            Unsafe.free(mem, 128, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testRecvCompactionPreservesOverlappingRemainder() throws Exception {
        String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
        try {
            System.setProperty(TLS_BUFFER_SIZE_PROP, "8192");
            TestUtils.assertMemoryLeak(() -> {
                final int total = 5000;
                final int step = 13;
                final byte[] expected = new byte[total];
                for (int i = 0; i < total; i++) {
                    expected[i] = (byte) ((i * 37 + 11) & 0xFF);
                }

                // Overlapping compaction in unwrapAndCompact() with remainder > 4096 bytes
                // (crosses Vect.memcpy's native threshold and overlapping-copy assertion).
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    setField(socket, "sslEngine", new SmallStepCopySslEngine(step));
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    for (int i = 0; i < total; i++) {
                        Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + i, expected[i]);
                    }
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(total);

                    long out = Unsafe.malloc(total, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int n = socket.recv(out, total);
                        Assert.assertEquals(total, n);
                        for (int i = 0; i < total; i++) {
                            Assert.assertEquals("unwrapInputBuffer byte mismatch at " + i, expected[i], Unsafe.getUnsafe().getByte(out + i));
                        }
                    } finally {
                        Unsafe.free(out, total, MemoryTag.NATIVE_DEFAULT);
                    }
                }

                // Overlapping compaction in drainUnwrapOutputBuffer() with remainder > 4096 bytes.
                try (JavaTlsClientSocket socket = newSocket()) {
                    invoke(socket, "prepareInternalBuffers");
                    setField(socket, "sslEngine", new RealisticOverflowSslEngine(expected));
                    setIntField(socket, "state", 2);

                    ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                    long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                    Unsafe.getUnsafe().putByte(unwrapInputBufferPtr, (byte) 0x17);
                    unwrapInputBuffer.position(0);
                    unwrapInputBuffer.limit(1);

                    long out = Unsafe.malloc(step, MemoryTag.NATIVE_DEFAULT);
                    try {
                        int offset = 0;
                        while (offset < total) {
                            int n = socket.recv(out, step);
                            Assert.assertTrue("expected positive read at offset " + offset, n > 0);
                            for (int i = 0; i < n; i++) {
                                Assert.assertEquals("unwrapOutputBuffer byte mismatch at " + (offset + i), expected[offset + i], Unsafe.getUnsafe().getByte(out + i));
                            }
                            offset += n;
                        }
                        Assert.assertEquals(total, offset);
                    } finally {
                        Unsafe.free(out, step, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            });
        } finally {
            restoreProp(TLS_BUFFER_SIZE_PROP, previous);
        }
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
            JavaTlsClientSocket socket = newSocket(eofFacade);
            socket.of(0);
            try {
                socket.startTlsSession("localhost", op -> {
                });
                Assert.fail("expected TlsSessionInitFailedException");
            } catch (TlsSessionInitFailedException ignored) {
            }
            Assert.assertEquals(0L, getLongField(socket, "wrapOutputBufferPtr"));
            Assert.assertEquals(0L, getLongField(socket, "unwrapInputBufferPtr"));
            Assert.assertEquals(0L, getLongField(socket, "unwrapOutputBufferPtr"));
            Assert.assertNull(getField(socket, "sslEngine"));
            socket.close();

            String previous = System.getProperty(TLS_BUFFER_SIZE_PROP);
            try {
                System.setProperty(TLS_BUFFER_SIZE_PROP, "-1");
                try (JavaTlsClientSocket badSize = newSocket(eofFacade)) {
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
    public void testRecvAndSendDoNotSpinOnUnsupportedRenegotiation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Stub SSLEngine returning OK with bytesConsumed == 0 && bytesProduced == 0
            // (the exact signal JSSE produces on unsupported post-handshake renegotiation).
            try (JavaTlsClientSocket socket = newSocket()) {
                invoke(socket, "prepareInternalBuffers");
                setField(socket, "sslEngine", new ZeroProgressOkSslEngine("AB".getBytes(StandardCharsets.US_ASCII)));
                setIntField(socket, "state", 2);

                ByteBuffer unwrapInputBuffer = getField(socket, "unwrapInputBuffer");
                long unwrapInputBufferPtr = getLongField(socket, "unwrapInputBufferPtr");
                Unsafe.getUnsafe().putByte(unwrapInputBufferPtr, (byte) 0x16);
                Unsafe.getUnsafe().putByte(unwrapInputBufferPtr + 1, (byte) 0x03);
                unwrapInputBuffer.position(0);
                unwrapInputBuffer.limit(2);

                long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                try {
                    // First unwrap produces "AB", second returns OK 0/0: recv returns already-unwrapped "AB".
                    Assert.assertEquals(2, socket.recv(buf, 16));
                    assertBytes("AB", buf, 2);
                    // Subsequent recv and send must immediately return -1 (session marked broken).
                    Assert.assertEquals(-1, socket.recv(buf, 16));
                    Assert.assertEquals(-1, socket.send(buf, 4));
                } finally {
                    Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
                }
            }

            // Send path directly hitting OK 0/0 without prior recv.
            try (JavaTlsClientSocket socket = newSocket()) {
                invoke(socket, "prepareInternalBuffers");
                setField(socket, "sslEngine", new ZeroProgressOkSslEngine(null));
                setIntField(socket, "state", 2);

                long buf = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                try {
                    Assert.assertEquals(-1, socket.send(buf, 4));
                } finally {
                    Unsafe.free(buf, 16, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testCloseDoesNotSpinOnZeroSendAndCleansUpOnThrow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // 1. sendRaw returning 0 (EWOULDBLOCK) while flushing close_notify must NOT spin forever.
            final AtomicInteger sendAttempts = new AtomicInteger();
            final AtomicBoolean delegateClosed = new AtomicBoolean();
            NetworkFacade zeroSendFacade = new NetworkFacadeImpl() {
                @Override
                public int close(int fd) {
                    delegateClosed.set(true);
                    return 0;
                }

                @Override
                public int sendRaw(int fd, long buffer, int bufferLen) {
                    sendAttempts.incrementAndGet();
                    return 0;
                }
            };
            JavaTlsClientSocket socket = newSocket(zeroSendFacade);
            socket.of(42);
            invoke(socket, "prepareInternalBuffers");
            setField(socket, "sslEngine", new CloseNotifyProducingSslEngine());
            setIntField(socket, "state", 2);

            socket.close();
            Assert.assertEquals("close() must break after one 0-byte send attempt", 1, sendAttempts.get());
            Assert.assertTrue(delegateClosed.get());
            Assert.assertTrue(socket.isClosed());
            Assert.assertEquals(0L, getLongField(socket, "wrapOutputBufferPtr"));

            // 2. RuntimeException thrown by sslEngine.wrap() during close() must still free buffers & close delegate.
            final AtomicBoolean closedOnThrow = new AtomicBoolean();
            NetworkFacade closeTrackingFacade = new NetworkFacadeImpl() {
                @Override
                public int close(int fd) {
                    closedOnThrow.set(true);
                    return 0;
                }
            };
            JavaTlsClientSocket throwingSocket = newSocket(closeTrackingFacade);
            throwingSocket.of(43);
            invoke(throwingSocket, "prepareInternalBuffers");
            setField(throwingSocket, "sslEngine", new ThrowingWrapOnCloseSslEngine());
            setIntField(throwingSocket, "state", 2);

            try {
                throwingSocket.close();
                Assert.fail("expected RuntimeException");
            } catch (RuntimeException expected) {
                Assert.assertEquals("injected wrap failure", expected.getMessage());
            }
            Assert.assertTrue("delegate must still be closed in finally", closedOnThrow.get());
            Assert.assertTrue(throwingSocket.isClosed());
            Assert.assertEquals(0L, getLongField(throwingSocket, "wrapOutputBufferPtr"));
            Assert.assertNull(getField(throwingSocket, "sslEngine"));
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
        TestUtils.assertMemoryLeak(() -> {
            final SSLContext serverSsl = TestTls.serverSslContext();
            final byte[] corruptRecord = {0x17, 0x03, 0x03, 0x00, 0x10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
            final CountDownLatch syncConsumed = new CountDownLatch(1);
            final CountDownLatch corruptSent = new CountDownLatch(1);
            final CountDownLatch corruptDone = new CountDownLatch(1);
            final AtomicReference<Throwable> corruptError = new AtomicReference<>();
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
                        // Sync barrier so any post-handshake record is drained before injecting the corrupt record.
                        raw.getOutputStream().write(TestTls.wrapToBytes(engine, "!".getBytes(StandardCharsets.US_ASCII), netOut));
                        raw.getOutputStream().flush();
                        Assert.assertTrue(syncConsumed.await(10, TimeUnit.SECONDS));

                        raw.getOutputStream().write(corruptRecord);
                        raw.getOutputStream().flush();
                        corruptSent.countDown();
                        corruptDone.await(10, TimeUnit.SECONDS);
                    } catch (Throwable th) {
                        corruptError.compareAndSet(null, th);
                    }
                }, "tls-corrupt-record-server");
                t.setDaemon(true);
                t.start();

                try (Socket rawTls = connectRawTlsSocket(port, NetworkFacadeImpl.INSTANCE)) {
                    Assert.assertEquals("!", new String(readExact(rawTls, 1), StandardCharsets.US_ASCII));
                    syncConsumed.countDown();
                    Assert.assertTrue(corruptSent.await(10, TimeUnit.SECONDS));
                    awaitReadableBytes(rawTls.getFd(), corruptRecord.length);
                    Assert.assertTrue("corrupt TLS record must be reported as closed", rawTls.isPeerClosed());
                    long out = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
                    try {
                        Assert.assertEquals("subsequent recv on broken TLS session must return -1", -1, rawTls.recv(out, 16));
                    } finally {
                        Unsafe.free(out, 16, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    syncConsumed.countDown();
                    corruptDone.countDown();
                    server.close();
                    t.join(5_000);
                }
                if (corruptError.get() != null) {
                    throw new AssertionError("corrupt record server failed", corruptError.get());
                }
            }
        });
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
                try (JavaTlsClientSocket socket = newSocket(closeOnlyFacade)) {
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
        return newSocket(new NoOpNetworkFacade());
    }

    private static JavaTlsClientSocket newSocket(NetworkFacade nf) throws Exception {
        java.lang.reflect.Constructor<JavaTlsClientSocket> constructor = JavaTlsClientSocket.class.getDeclaredConstructor(
                NetworkFacade.class,
                org.slf4j.Logger.class,
                ClientTlsConfiguration.class
        );
        constructor.setAccessible(true);
        return constructor.newInstance(
                nf,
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

    private static final class SmallStepCopySslEngine extends StubSslEngine {
        private final int step;

        private SmallStepCopySslEngine(int step) {
            this.step = step;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            if (!src.hasRemaining()) {
                return new SSLEngineResult(
                        SSLEngineResult.Status.BUFFER_UNDERFLOW,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        0,
                        0
                );
            }
            ByteBuffer dst = dsts[offset];
            int n = Math.min(step, Math.min(src.remaining(), dst.remaining()));
            for (int i = 0; i < n; i++) {
                dst.put(src.get());
            }
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    n,
                    n
            );
        }
    }

    private static final class ZeroProgressOkSslEngine extends StubSslEngine {
        private final byte[] firstPlaintext;
        private boolean emittedFirst;

        private ZeroProgressOkSslEngine(byte[] firstPlaintext) {
            this.firstPlaintext = firstPlaintext;
        }

        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            if (firstPlaintext != null && !emittedFirst) {
                emittedFirst = true;
                ByteBuffer dst = dsts[offset];
                dst.put(firstPlaintext);
                src.position(src.position() + 1);
                return new SSLEngineResult(
                        SSLEngineResult.Status.OK,
                        SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                        1,
                        firstPlaintext.length
                );
            }
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NEED_WRAP,
                    0,
                    0
            );
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) {
            return new SSLEngineResult(
                    SSLEngineResult.Status.OK,
                    SSLEngineResult.HandshakeStatus.NEED_UNWRAP,
                    0,
                    0
            );
        }
    }

    private static final class CloseNotifyProducingSslEngine extends StubSslEngine {
        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            throw new AssertionError("unexpected unwrap");
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) {
            dst.put((byte) 0x15);
            dst.put((byte) 0x03);
            dst.put((byte) 0x03);
            return new SSLEngineResult(
                    SSLEngineResult.Status.CLOSED,
                    SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING,
                    0,
                    3
            );
        }
    }

    private static final class ThrowingWrapOnCloseSslEngine extends StubSslEngine {
        @Override
        public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) {
            throw new AssertionError("unexpected unwrap");
        }

        @Override
        public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) {
            throw new RuntimeException("injected wrap failure");
        }
    }

    private static final class AdjacentSlotGuard {
        private static final byte PRIMITIVE_SENTINEL = 1;
        private final boolean isReference;
        private final String label;
        private final long offset;
        private final byte originalByte;
        private final Object originalObject;
        private final Object sentinelObject;

        private AdjacentSlotGuard(
                String label,
                long offset,
                boolean isReference,
                byte originalByte,
                Object originalObject,
                Object sentinelObject
        ) {
            this.label = label;
            this.offset = offset;
            this.isReference = isReference;
            this.originalByte = originalByte;
            this.originalObject = originalObject;
            this.sentinelObject = sentinelObject;
        }

        static AdjacentSlotGuard install(ByteBuffer buf, long tailOffset) throws Exception {
            Field overlapping = null;
            long overlappingOffset = -1;
            for (Class<?> c = buf.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
                for (Field f : c.getDeclaredFields()) {
                    if (Modifier.isStatic(f.getModifiers())) {
                        continue;
                    }
                    long off = Unsafe.getUnsafe().objectFieldOffset(f);
                    if (off >= tailOffset && off < tailOffset + 4 && (overlapping == null || off < overlappingOffset)) {
                        overlapping = f;
                        overlappingOffset = off;
                    }
                }
            }

            if (overlapping == null || overlapping.getType().isPrimitive()) {
                long off = overlapping == null ? tailOffset : overlappingOffset;
                String label = overlapping == null
                        ? "padding@" + off
                        : overlapping.getDeclaringClass().getSimpleName() + "." + overlapping.getName() + "@" + off;
                byte orig = Unsafe.getUnsafe().getByte(buf, off);
                Unsafe.getUnsafe().putByte(buf, off, PRIMITIVE_SENTINEL);
                return new AdjacentSlotGuard(label, off, false, orig, null, null);
            }

            Class<?> type = overlapping.getType();
            String label = overlapping.getDeclaringClass().getSimpleName() + "." + overlapping.getName() + "@" + overlappingOffset;
            Object orig = Unsafe.getUnsafe().getObject(buf, overlappingOffset);
            Object sentinel = orig != null ? orig : createReferenceSentinel(type);
            if (orig == null) {
                Unsafe.getUnsafe().putObject(buf, overlappingOffset, sentinel);
            }
            return new AdjacentSlotGuard(label, overlappingOffset, true, (byte) 0, orig, sentinel);
        }

        private static Object createReferenceSentinel(Class<?> type) throws Exception {
            if (type == byte[].class) {
                return new byte[1];
            }
            if ("java.lang.foreign.MemorySegment".equals(type.getName())) {
                return type.getMethod("ofArray", byte[].class).invoke(null, new Object[]{new byte[1]});
            }
            return new Object();
        }

        void assertIntact(ByteBuffer buf) {
            if (isReference) {
                Assert.assertSame("adjacent slot " + label + " was corrupted", sentinelObject, Unsafe.getUnsafe().getObject(buf, offset));
            } else {
                Assert.assertEquals("adjacent slot " + label + " was corrupted", PRIMITIVE_SENTINEL, Unsafe.getUnsafe().getByte(buf, offset));
            }
        }

        void restore(ByteBuffer buf) {
            if (isReference) {
                Unsafe.getUnsafe().putObject(buf, offset, originalObject);
            } else {
                Unsafe.getUnsafe().putByte(buf, offset, originalByte);
            }
        }
    }
}
