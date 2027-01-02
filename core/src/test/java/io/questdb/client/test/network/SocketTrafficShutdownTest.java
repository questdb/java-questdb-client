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

import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.network.JavaTlsClientSocket;
import io.questdb.client.network.JavaTlsClientSocketFactory;
import io.questdb.client.network.Kqueue;
import io.questdb.client.network.KqueueFacade;
import io.questdb.client.network.KqueueFacadeImpl;
import io.questdb.client.network.Net;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.client.network.PlainSocket;
import io.questdb.client.network.PlainSocketFactory;
import io.questdb.client.network.Socket;
import io.questdb.client.network.SocketReadinessWaiter;
import io.questdb.client.network.TlsSessionInitFailedException;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Os;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.tools.ConnectStepNetworkFacade;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.io.InputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class SocketTrafficShutdownTest {
    private static final NetworkFacade NF = NetworkFacadeImpl.INSTANCE;

    private static final class CloseRecordingNetworkFacade extends NetworkFacadeImpl {
        private int closeCount;
        private int lastCloseResult = Integer.MIN_VALUE;
        private int lastClosedFd = -1;

        @Override
        public int close(int fd) {
            closeCount++;
            lastClosedFd = fd;
            lastCloseResult = super.close(fd);
            return lastCloseResult;
        }
    }

    private static class CompatibilityNetworkFacade implements NetworkFacade {
        private final AtomicInteger closeCount;

        private CompatibilityNetworkFacade(AtomicInteger closeCount) {
            this.closeCount = closeCount;
        }

        @Override
        public int close(int fd) {
            closeCount.incrementAndGet();
            return 0;
        }

        @Override
        public void close(int fd, org.slf4j.Logger logger) {
            close(fd);
        }

        @Override
        public void configureKeepAlive(int fd) {
        }

        @Override
        public int configureNonBlocking(int fd) {
            return 0;
        }

        @Override
        public int connect(int fd, long pSockaddr) {
            return 0;
        }

        @Override
        public int connectAddrInfo(int fd, long pAddrInfo) {
            return 0;
        }

        @Override
        public int connectAddrInfoTimeout(int fd, long pAddrInfo, int timeoutMillis) {
            return 0;
        }

        @Override
        public int errno() {
            return 0;
        }

        @Override
        public void freeAddrInfo(long pAddrInfo) {
        }

        @Override
        public void freeSockAddr(long pSockaddr) {
        }

        @Override
        public long getAddrInfo(CharSequence host, int port) {
            return 0;
        }

        @Override
        public int getSndBuf(int fd) {
            return 0;
        }

        @Override
        public int recvRaw(int fd, long buffer, int bufferLen) {
            return 0;
        }

        @Override
        public int sendRaw(int fd, long buffer, int bufferLen) {
            return 0;
        }

        @Override
        public int sendToRaw(int fd, long lo, int len, long socketAddress) {
            return 0;
        }

        @Override
        public int sendToRawScatter(int fd, long segmentsPtr, int segmentCount, long socketAddress) {
            return 0;
        }

        @Override
        public int setMulticastInterface(int fd, int ipv4Address) {
            return 0;
        }

        @Override
        public int setMulticastTtl(int fd, int ttl) {
            return 0;
        }

        @Override
        public boolean setSndBuf(int fd, int size) {
            return false;
        }

        @Override
        public int setTcpNoDelay(int fd, boolean noDelay) {
            return 0;
        }

        @Override
        public long sockaddr(int address, int port) {
            return 0;
        }

        @Override
        public int socketTcp(boolean blocking) {
            return 0;
        }

        @Override
        public int socketUdp() {
            return 0;
        }

        @Override
        public boolean testConnection(int fd, long buffer, int bufferSize) {
            return false;
        }
    }

    private static class CompatibilitySocket implements Socket {
        private final AtomicInteger closeCount;

        private CompatibilitySocket(AtomicInteger closeCount) {
            this.closeCount = closeCount;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }

        @Override
        public int getFd() {
            return -1;
        }

        @Override
        public boolean isClosed() {
            return false;
        }

        @Override
        public void of(int fd) {
        }

        @Override
        public int recv(long bufferPtr, int bufferLen) {
            return -1;
        }

        @Override
        public int send(long bufferPtr, int bufferLen) {
            return -1;
        }

        @Override
        public void startTlsSession(CharSequence peerName, SocketReadinessWaiter waiter) throws TlsSessionInitFailedException {
        }

        @Override
        public boolean supportsTls() {
            return false;
        }

        @Override
        public int tlsIO(int readinessFlags) {
            return 0;
        }

        @Override
        public boolean wantsTlsWrite() {
            return false;
        }
    }

    @Test
    public void testCompatibilityDefaultsDoNotBypassCustomTransportOwnership() {
        AtomicInteger facadeCloseCount = new AtomicInteger();
        NetworkFacade customFacade = new CompatibilityNetworkFacade(facadeCloseCount);

        PlainSocket plainSocket = new PlainSocket(customFacade, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));
        plainSocket.of(42);
        assertUnsupported(plainSocket::closeTraffic);
        Assert.assertEquals("facade compatibility fallback must not release a synthetic descriptor",
                0, facadeCloseCount.get());
        Assert.assertEquals(42, plainSocket.getFd());
        plainSocket.close();
        Assert.assertEquals(1, facadeCloseCount.get());

        AtomicInteger socketCloseCount = new AtomicInteger();
        Socket customSocket = new CompatibilitySocket(socketCloseCount);
        assertUnsupported(customSocket::closeTraffic);
        Assert.assertEquals("socket compatibility fallback must not run destructive close",
                0, socketCloseCount.get());
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownAfterPeerDisconnectRetainsFd() throws Exception {
        assertPlainSocketShutdownAfterPeerCloseRetainsFd(false);
    }

    @Test
    public void testPlainSocketShutdownFailureStillThrows() {
        AtomicInteger closeCount = new AtomicInteger();
        NetworkFacade failingFacade = new CompatibilityNetworkFacade(closeCount) {
            @Override
            public int errno() {
                return 1234;
            }

            @Override
            public int shutdown(int fd) {
                Assert.assertEquals(42, fd);
                return -1;
            }
        };
        PlainSocket socket = new PlainSocket(failingFacade, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));
        socket.of(42);

        try {
            socket.closeTraffic();
            Assert.fail("expected genuine traffic shutdown failure");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("could not shut down socket traffic [fd=42, errno=1234]", expected.getMessage());
        } finally {
            socket.close();
        }

        Assert.assertTrue(socket.isClosed());
        Assert.assertEquals("full close must release facade ownership exactly once", 1, closeCount.get());
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownAfterPeerResetRetainsFd() throws Exception {
        assertPlainSocketShutdownAfterPeerCloseRetainsFd(true);
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownBeforeRecvOnPeerResetRetainsFd() throws Exception {
        CloseRecordingNetworkFacade nf = new CloseRecordingNetworkFacade();
        Socket socket = new PlainSocket(nf, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));

        int fd = -1;
        int doorbell = -1;
        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            long addrInfo = NF.getAddrInfo("127.0.0.1", listener.getLocalPort());
            Assert.assertNotEquals(-1L, addrInfo);
            try {
                fd = NF.socketTcp(true);
                Assert.assertTrue("could not allocate client socket", fd >= 0);
                Assert.assertEquals(0, NF.connectAddrInfoTimeout(fd, addrInfo, 5_000));
            } finally {
                NF.freeAddrInfo(addrInfo);
            }

            doorbell = Net.doorbellCreate();
            Assert.assertTrue("could not allocate doorbell", doorbell >= 0);

            try (java.net.Socket peer = listener.accept()) {
                socket.of(fd);
                int retainedFd = fd;
                fd = -1;

                peer.setSoLinger(true, 0);
                peer.close();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                int rc = 0;
                while (rc == 0) {
                    long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                    if (remainingMillis <= 0) {
                        break;
                    }
                    rc = Net.awaitReadableOrRing(retainedFd, doorbell, (int) remainingMillis);
                }
                Assert.assertTrue("client must observe peer reset readiness before recv", rc > 0);

                assertCloseTrafficRetainsFdAndCloseReleases(socket, nf, retainedFd);
            }
        } finally {
            socket.close();
            if (doorbell != -1) {
                Net.doorbellClose(doorbell);
            }
            if (fd != -1) {
                NF.close(fd);
            }
        }
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownOnUnconnectedSocketRetainsFd() {
        CloseRecordingNetworkFacade nf = new CloseRecordingNetworkFacade();
        Socket socket = new PlainSocket(nf, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));
        int fd = NF.socketTcp(true);
        Assert.assertTrue("could not allocate client socket", fd > -1);
        socket.of(fd);
        try {
            assertCloseTrafficRetainsFdAndCloseReleases(socket, nf, fd);
        } finally {
            socket.close();
        }
    }

    @Test
    public void testNetShutdownRejectsInvalidAndNonSocketDescriptors() {
        int invalidRc = Net.shutdown(-1);
        int invalidErrno = Os.errno();
        Assert.assertEquals(-1, invalidRc);
        Assert.assertNotEquals(0, invalidErrno);

        int doorbell = Net.doorbellCreate();
        Assert.assertTrue("could not allocate doorbell", doorbell >= 0);
        try {
            int nonSocketRc = Net.shutdown(doorbell);
            int nonSocketErrno = Os.errno();
            Assert.assertEquals(-1, nonSocketRc);
            Assert.assertNotEquals(0, nonSocketErrno);
        } finally {
            Net.doorbellClose(doorbell);
        }
    }

    @Test
    public void testNetShutdownRejectsNonSocketThatReusesClosedSocketDescriptor() {
        // On Windows, a socket closed without closesocket() can leave Winsock state behind for its
        // handle value, which a doorbell may then reuse.
        boolean isReused = false;
        for (int i = 0; i < 100; i++) {
            int fd = NF.socketTcp(true);
            Assert.assertTrue("could not allocate socket", fd >= 0);
            Assert.assertEquals(0, NF.close(fd));

            int doorbell = Net.doorbellCreate();
            Assert.assertTrue("could not allocate doorbell", doorbell >= 0);
            try {
                isReused |= doorbell == fd;
                Assert.assertEquals(-1, Net.shutdown(doorbell));
            } finally {
                Net.doorbellClose(doorbell);
            }
        }
        Assume.assumeTrue("the OS never reused a socket descriptor", isReused);
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownBeforeRecvReturnsDisconnectAndRetainsFd() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CloseRecordingNetworkFacade nf = new CloseRecordingNetworkFacade();
            Socket socket = new PlainSocket(nf, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));
            AtomicInteger recvResult = new AtomicInteger(Integer.MIN_VALUE);
            AtomicReference<Throwable> recvFailure = new AtomicReference<>();

            long buffer = 0;
            int fd = -1;
            Thread waiter = null;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                fd = connectBlockingLoopbackSocket(listener.getLocalPort());

                try (java.net.Socket peer = listener.accept()) {
                    socket.of(fd);
                    int retainedFd = fd;
                    fd = -1;
                    buffer = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);
                    long recvBuffer = buffer;

                    socket.closeTraffic();

                    waiter = new Thread(() -> {
                        try {
                            recvResult.set(socket.recv(recvBuffer, 1));
                        } catch (Throwable t) {
                            recvFailure.set(t);
                        }
                    }, "socket-traffic-recv-after-shutdown");
                    waiter.setDaemon(true);
                    waiter.start();

                    waiter.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("recv after shutdown must not block", waiter.isAlive());
                    Assert.assertNull("native receive failed", recvFailure.get());
                    Assert.assertTrue("recv after shutdown must return disconnect", recvResult.get() < 0);
                    assertTrafficClosedRetainsFdAndCloseReleases(socket, nf, retainedFd);
                }
            } finally {
                boolean isWaiterAlive = closeSocketAndJoinWaiter(socket, waiter);
                if (buffer != 0 && !isWaiterAlive) {
                    Unsafe.free(buffer, 1, MemoryTag.NATIVE_DEFAULT);
                }
                if (fd != -1) {
                    NF.close(fd);
                }
            }
        });
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownWakesBlockingRecvUnderConcurrentRace() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            long buffer = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);
            boolean isAnyWaiterAlive = false;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = listener.getLocalPort();

                for (int i = 0; i < 64; i++) {
                    boolean isMainLeading = (i & 1) == 0;
                    CountDownLatch waiterReady = new CountDownLatch(1);
                    AtomicBoolean go = new AtomicBoolean();
                    AtomicBoolean aborted = new AtomicBoolean();
                    NetworkFacade nf = isMainLeading ? NF : new NetworkFacadeImpl() {
                        @Override
                        public int recvRaw(int socketFd, long buf, int bufLen) {
                            waiterReady.countDown();
                            return super.recvRaw(socketFd, buf, bufLen);
                        }
                    };
                    Socket socket = new PlainSocket(nf, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));
                    AtomicInteger recvResult = new AtomicInteger(Integer.MIN_VALUE);
                    AtomicReference<Throwable> recvFailure = new AtomicReference<>();

                    int fd = -1;
                    Thread waiter = null;
                    try {
                        fd = connectBlockingLoopbackSocket(port);
                        try (java.net.Socket peer = listener.accept()) {
                            socket.of(fd);
                            int retainedFd = fd;
                            fd = -1;

                            waiter = new Thread(() -> {
                                try {
                                    if (isMainLeading) {
                                        waiterReady.countDown();
                                        while (!go.get() && !aborted.get()) {
                                            // Spin so waiter and main collide right at native entry.
                                        }
                                        if (aborted.get()) {
                                            return;
                                        }
                                    }
                                    recvResult.set(socket.recv(buffer, 1));
                                } catch (Throwable t) {
                                    recvFailure.set(t);
                                }
                            }, "socket-traffic-recv-race-" + i);
                            waiter.setDaemon(true);
                            waiter.start();

                            Assert.assertTrue("waiter did not reach race point on iteration " + i,
                                    waiterReady.await(5, TimeUnit.SECONDS));
                            if (isMainLeading) {
                                go.set(true);
                            }
                            socket.closeTraffic();

                            waiter.join(TimeUnit.SECONDS.toMillis(5));
                            Assert.assertFalse("shutdown did not wake native receive on iteration " + i, waiter.isAlive());
                            Assert.assertNull("native receive failed on iteration " + i, recvFailure.get());
                            Assert.assertTrue("shutdown must disconnect native receive on iteration " + i, recvResult.get() < 0);
                            Assert.assertEquals("traffic cancellation must retain fd ownership", retainedFd, socket.getFd());
                            Assert.assertFalse("traffic cancellation must not perform full close", socket.isClosed());

                            socket.close();
                            Assert.assertTrue("full close must release the retained fd", socket.isClosed());
                        }
                    } finally {
                        aborted.set(true);
                        boolean isWaiterAlive = true;
                        try {
                            isWaiterAlive = closeSocketAndJoinWaiter(socket, waiter);
                        } finally {
                            if (isWaiterAlive) {
                                isAnyWaiterAlive = true;
                            }
                        }
                        if (fd != -1) {
                            NF.close(fd);
                        }
                    }
                }
            } finally {
                if (!isAnyWaiterAlive) {
                    Unsafe.free(buffer, 1, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownWakesMacOsKqueueAndRetainsFd() throws Exception {
        assertShutdownWakesMacOsKqueue(new PlainSocket(NF, LoggerFactory.getLogger(SocketTrafficShutdownTest.class)));
    }

    @Test(timeout = 30_000L)
    public void testPlainSocketShutdownWakesWindowsRecvAndRetainsFd() throws Exception {
        Assume.assumeTrue("real Winsock cancellation coverage runs on Windows", Os.type == Os.WINDOWS);

        TestUtils.assertMemoryLeak(() -> {
            AtomicBoolean recvDone = new AtomicBoolean();
            AtomicInteger recvResult = new AtomicInteger(Integer.MIN_VALUE);
            AtomicReference<Throwable> recvFailure = new AtomicReference<>();
            CountDownLatch recvStarted = new CountDownLatch(1);
            NetworkFacade recvLatchFacade = new NetworkFacadeImpl() {
                @Override
                public int recvRaw(int fd, long buffer, int bufferLen) {
                    recvStarted.countDown();
                    return super.recvRaw(fd, buffer, bufferLen);
                }
            };
            Socket socket = new PlainSocket(recvLatchFacade, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));

            long buffer = 0;
            int fd = -1;
            Thread waiter = null;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                fd = connectBlockingLoopbackSocket(listener.getLocalPort());

                try (java.net.Socket peer = listener.accept()) {
                    socket.of(fd);
                    int retainedFd = fd;
                    fd = -1;
                    buffer = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);
                    long recvBuffer = buffer;

                    waiter = new Thread(() -> {
                        try {
                            recvResult.set(socket.recv(recvBuffer, 1));
                        } catch (Throwable t) {
                            recvFailure.set(t);
                        } finally {
                            recvDone.set(true);
                        }
                    }, "socket-traffic-windows-recv-waiter");
                    waiter.setDaemon(true);
                    waiter.start();

                    Assert.assertTrue("waiter did not reach the receive call",
                            recvStarted.await(5, TimeUnit.SECONDS));
                    Assert.assertFalse("peer unexpectedly made the receive complete", recvDone.get());

                    socket.closeTraffic();

                    waiter.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("shutdown did not wake the native receive", waiter.isAlive());
                    Assert.assertNull("native receive failed", recvFailure.get());
                    Assert.assertTrue("shutdown must disconnect the native receive", recvResult.get() < 0);
                    Assert.assertEquals("traffic cancellation must retain fd ownership", retainedFd, socket.getFd());
                    Assert.assertFalse("traffic cancellation must not perform full close", socket.isClosed());
                    Assert.assertTrue("shutdown must leave the Winsock descriptor allocated", NF.getSndBuf(retainedFd) > 0);

                    socket.close();
                    Assert.assertTrue("full close must release the retained fd", socket.isClosed());
                    Assert.assertEquals("released Winsock descriptor must reject socket operations", -1, NF.getSndBuf(retainedFd));
                }
            } finally {
                boolean isWaiterAlive = closeSocketAndJoinWaiter(socket, waiter);
                if (buffer != 0 && !isWaiterAlive) {
                    Unsafe.free(buffer, 1, MemoryTag.NATIVE_DEFAULT);
                }
                if (fd != -1) {
                    NF.close(fd);
                }
            }
        });
    }

    @Test
    public void testTlsSocketTrafficGatePreservesTlsStateUntilFullClose() throws Exception {
        AtomicInteger closeCount = new AtomicInteger();
        AtomicInteger shutdownCount = new AtomicInteger();
        NetworkFacade facade = (NetworkFacade) Proxy.newProxyInstance(
                NetworkFacade.class.getClassLoader(),
                new Class<?>[]{NetworkFacade.class},
                (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        closeCount.incrementAndGet();
                        return method.getReturnType() == int.class ? 0 : null;
                    }
                    if ("shutdown".equals(method.getName())) {
                        shutdownCount.incrementAndGet();
                        return 0;
                    }
                    if (method.getReturnType() == boolean.class) {
                        return false;
                    }
                    if (method.getReturnType() == int.class) {
                        return 0;
                    }
                    if (method.getReturnType() == long.class) {
                        return 0L;
                    }
                    return null;
                }
        );
        JavaTlsClientSocket socket = (JavaTlsClientSocket) JavaTlsClientSocketFactory
                .INSECURE_NO_VALIDATION.newInstance(
                        facade,
                        LoggerFactory.getLogger(SocketTrafficShutdownTest.class)
                );
        socket.of(42);
        socket.setTlsStateForTesting(SSLContext.getDefault().createSSLEngine());
        JavaTlsClientSocket.TlsStateForTesting tlsState = socket.snapshotTlsStateForTesting();

        try {
            socket.closeTraffic();

            JavaTlsClientSocket.TlsStateForTesting stateAfterTrafficClose =
                    socket.snapshotTlsStateForTesting();
            Assert.assertTrue("traffic cancellation must preserve TLS state and buffer references",
                    tlsState.hasSameStateForTesting(stateAfterTrafficClose));
            Assert.assertEquals(1, shutdownCount.get());
            Assert.assertEquals("traffic cancellation must not release the delegate fd", 0, closeCount.get());
            Assert.assertEquals(42, socket.getFd());
            Assert.assertFalse(socket.isClosed());
        } finally {
            // Restore a valid plaintext state so full close does not attempt a
            // synthetic TLS close_notify with uninitialised session buffers.
            socket.setPlaintextStateForTesting();
            socket.close();
        }
        Assert.assertEquals(1, closeCount.get());
        Assert.assertTrue(socket.isClosed());
    }

    @Test(timeout = 30_000L)
    public void testTlsSocketTrafficGateUsesDelegateShutdownAndRetainsFd() throws Exception {
        assertShutdownWakesMacOsKqueue(JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION.newInstance(
                NF,
                LoggerFactory.getLogger(SocketTrafficShutdownTest.class)
        ));
    }

    private static void assertCloseTrafficRetainsFdAndCloseReleases(
            Socket socket,
            CloseRecordingNetworkFacade nf,
            int retainedFd
    ) {
        socket.closeTraffic();
        socket.closeTraffic();
        assertTrafficClosedRetainsFdAndCloseReleases(socket, nf, retainedFd);
    }

    private static void assertPlainSocketShutdownAfterPeerCloseRetainsFd(boolean resetPeer) throws Exception {
        CloseRecordingNetworkFacade nf = new CloseRecordingNetworkFacade();
        Socket socket = new PlainSocket(nf, LoggerFactory.getLogger(SocketTrafficShutdownTest.class));

        long buffer = 0;
        int fd = -1;
        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            fd = connectBlockingLoopbackSocket(listener.getLocalPort());

            try (java.net.Socket peer = listener.accept()) {
                socket.of(fd);
                int retainedFd = fd;
                fd = -1;
                buffer = Unsafe.malloc(1, MemoryTag.NATIVE_DEFAULT);

                if (resetPeer) {
                    peer.setSoLinger(true, 0);
                }
                peer.close();
                Assert.assertTrue(
                        resetPeer ? "client must observe the peer reset" : "client must observe the peer disconnect",
                        socket.recv(buffer, 1) < 0
                );

                assertCloseTrafficRetainsFdAndCloseReleases(socket, nf, retainedFd);
            }
        } finally {
            socket.close();
            if (buffer != 0) {
                Unsafe.free(buffer, 1, MemoryTag.NATIVE_DEFAULT);
            }
            if (fd != -1) {
                NF.close(fd);
            }
        }
    }

    private static void assertShutdownWakesMacOsKqueue(Socket socket) throws Exception {
        Assume.assumeTrue("real kqueue cancellation coverage runs on macOS", Os.type == Os.DARWIN);

        AtomicBoolean pollDone = new AtomicBoolean();
        AtomicInteger pollResult = new AtomicInteger(Integer.MIN_VALUE);
        AtomicReference<Throwable> pollFailure = new AtomicReference<>();
        CountDownLatch pollEntered = new CountDownLatch(1);
        KqueueFacade facade = new KqueueFacade() {
            private final KqueueFacade delegate = KqueueFacadeImpl.INSTANCE;

            @Override
            public NetworkFacade getNetworkFacade() {
                return delegate.getNetworkFacade();
            }

            @Override
            public int kevent(int kq, long changeList, int nChanges, long eventList, int nEvents, int timeout) {
                if (eventList != 0 && nEvents > 0) {
                    pollEntered.countDown();
                }
                return delegate.kevent(kq, changeList, nChanges, eventList, nEvents, timeout);
            }

            @Override
            public int kqueue() {
                return delegate.kqueue();
            }
        };

        int fd = -1;
        Thread waiter = null;
        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            long addrInfo = NF.getAddrInfo("127.0.0.1", listener.getLocalPort());
            Assert.assertNotEquals(-1L, addrInfo);
            try {
                fd = NF.socketTcp(true);
                Assert.assertTrue("could not allocate client socket", fd >= 0);
                Assert.assertEquals(0, NF.connectAddrInfoTimeout(fd, addrInfo, 5_000));
            } finally {
                NF.freeAddrInfo(addrInfo);
            }

            try (java.net.Socket peer = listener.accept(); Kqueue kqueue = new Kqueue(facade, 1)) {
                try {
                    Assert.assertEquals(0, NF.configureNonBlocking(fd));
                    socket.of(fd);
                    int retainedFd = fd;
                    fd = -1;

                    kqueue.setWriteOffset(0);
                    kqueue.readFD(retainedFd, 0);
                    Assert.assertEquals(0, kqueue.register(1));

                    waiter = new Thread(() -> {
                        try {
                            pollResult.set(kqueue.poll(10_000));
                        } catch (Throwable t) {
                            pollFailure.set(t);
                        } finally {
                            pollDone.set(true);
                        }
                    }, "socket-traffic-kqueue-waiter");
                    waiter.start();

                    Assert.assertTrue("waiter did not enter the native kqueue wait",
                            pollEntered.await(5, TimeUnit.SECONDS));
                    Assert.assertFalse("peer unexpectedly made the read wait ready", pollDone.get());

                    socket.closeTraffic();

                    waiter.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("shutdown did not wake the native kqueue wait", waiter.isAlive());
                    Assert.assertNull("native kqueue wait failed", pollFailure.get());
                    Assert.assertTrue("shutdown must produce a readiness event", pollResult.get() > 0);
                    Assert.assertEquals("traffic cancellation must retain fd ownership", retainedFd, socket.getFd());
                    Assert.assertFalse("traffic cancellation must not perform full close", socket.isClosed());

                    socket.close();
                    Assert.assertTrue("full close must release the retained fd", socket.isClosed());
                } finally {
                    socket.closeTraffic();
                    if (waiter != null) {
                        waiter.join(TimeUnit.SECONDS.toMillis(5));
                    }
                    socket.close();
                }
            }
        } finally {
            if (fd != -1) {
                NF.close(fd);
            }
        }
    }

    @Test(timeout = 30_000L)
    public void testWebSocketClientCloseTrafficEndsAConnectAtEveryStep() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                for (ConnectStepNetworkFacade.Step step : ConnectStepNetworkFacade.UNCONNECTED_STEPS) {
                    for (int i = 0; i < 4; i++) {
                        final boolean isTls = i % 2 == 1;
                        final int connectTimeoutMillis = i < 2 ? 0 : 5_000;
                        final String message = step + ", tls=" + isTls + ", timeout=" + connectTimeoutMillis;
                        final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade(step);
                        try (WebSocketClient client = WebSocketClientFactory.newInstance(
                                nf.newConfiguration(),
                                isTls ? JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION : PlainSocketFactory.INSTANCE)) {
                            client.setConnectTimeout(connectTimeoutMillis);
                            nf.hook = client::closeTraffic;
                            assertTrafficClosed(message, client, listener.getLocalPort());
                            Assert.assertEquals(message, 1, nf.sockets.get());
                            Assert.assertEquals(message, step == ConnectStepNetworkFacade.Step.SOCKET ? 0 : 1, nf.lookups.get());
                            Assert.assertEquals(message, step == ConnectStepNetworkFacade.Step.CONNECT ? 1 : 0, nf.connects.get());
                            Assert.assertEquals(message, 0, nf.sends.get());
                            Assert.assertEquals(message, 0, nf.openAddrInfos.get());
                            // The client is still open here and must not need close() to give the socket back.
                            Assert.assertEquals(message, 0, nf.openSockets.get());

                            nf.hook = null;
                            assertTrafficClosed(message + ", again", client, listener.getLocalPort());
                        }
                    }
                }
            }
        });
    }

    /**
     * The client remembers a closeTraffic() whose shutdown fails, too.
     */
    @Test(timeout = 30_000L)
    public void testWebSocketClientCloseTrafficThatFailsEndsAConnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade(ConnectStepNetworkFacade.Step.LOOKUP);
            nf.isShutdownFailing = true;
            try (WebSocketClient client = WebSocketClientFactory.newPlainTextInstance(nf.newConfiguration())) {
                nf.hook = () -> {
                    try {
                        client.closeTraffic();
                        Assert.fail("closeTraffic() must report the failed shutdown");
                    } catch (IllegalStateException expected) {
                        Assert.assertEquals(1, nf.shutdowns.get());
                    }
                };
                assertTrafficClosed("failed shutdown", client, 1);
            }
            Assert.assertEquals(0, nf.connects.get());
            Assert.assertEquals(0, nf.openAddrInfos.get());
            Assert.assertEquals(0, nf.openSockets.get());
        });
    }

    @Test(timeout = 30_000L)
    public void testWebSocketClientCloseTrafficHoldsUntilDisconnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket listener1 = new ServerSocket(); ServerSocket listener2 = new ServerSocket()) {
                listener1.bind(new InetSocketAddress("127.0.0.1", 0));
                listener2.bind(new InetSocketAddress("127.0.0.1", 0));
                final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade(ConnectStepNetworkFacade.Step.SOCKET);
                try (WebSocketClient client = WebSocketClientFactory.newPlainTextInstance(nf.newConfiguration())) {
                    // Before the first connect.
                    client.closeTraffic();
                    assertTrafficClosed("new client", client, listener1.getLocalPort());
                    assertTrafficClosed("after a failed connect", client, listener1.getLocalPort());
                    Assert.assertEquals(0, nf.connects.get());

                    client.disconnect();
                    client.connect("127.0.0.1", listener1.getLocalPort());
                    Assert.assertEquals(1, nf.connects.get());

                    // connect() to another address drops the old connection on its own.
                    client.closeTraffic();
                    assertTrafficClosed("another address", client, listener2.getLocalPort());
                    Assert.assertEquals(1, nf.connects.get());
                    Assert.assertEquals(0, nf.openSockets.get());

                    client.disconnect();
                    client.connect("127.0.0.1", listener2.getLocalPort());
                    Assert.assertEquals(2, nf.connects.get());
                    Assert.assertEquals(1, nf.openSockets.get());
                }
                Assert.assertEquals(0, nf.openAddrInfos.get());
                Assert.assertEquals(0, nf.openSockets.get());
            }
        });
    }

    /**
     * A connect can fail for its own reason right after closeTraffic(). The client still remembers the call.
     */
    @Test(timeout = 30_000L)
    public void testWebSocketClientCloseTrafficOutlastsAFailedConnect() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (ServerSocket silent = new ServerSocket()) {
                silent.bind(new InetSocketAddress("127.0.0.1", 0));
                final Object[][] rows = {
                        // the failure, the step at which closeTraffic() comes, and whether its shutdown fails
                        {"could not resolve host", ConnectStepNetworkFacade.Step.LOOKUP, false},
                        {"could not connect", ConnectStepNetworkFacade.Step.CONNECT, false},
                        {"could not configure non-blocking", ConnectStepNetworkFacade.Step.NON_BLOCKING, false},
                        {"could not start TLS session", ConnectStepNetworkFacade.Step.SEND, false},
                        // The handshake waits for the silent server. The Windows client looks for the stop before each wait.
                        {Os.type == Os.WINDOWS ? "socket traffic closed" : "timed out", ConnectStepNetworkFacade.Step.SEND, true},
                };
                for (Object[] row : rows) {
                    final String failure = (String) row[0];
                    final ConnectStepNetworkFacade nf = new ConnectStepNetworkFacade((ConnectStepNetworkFacade.Step) row[1]);
                    nf.isLookupFailing = failure.equals("could not resolve host");
                    nf.isNonBlockingFailing = failure.equals("could not configure non-blocking");
                    nf.isShutdownFailing = (boolean) row[2];
                    final boolean isTls = row[1] == ConnectStepNetworkFacade.Step.SEND;
                    try (WebSocketClient client = WebSocketClientFactory.newInstance(
                            nf.newConfiguration(),
                            isTls ? JavaTlsClientSocketFactory.INSECURE_NO_VALIDATION : PlainSocketFactory.INSTANCE)) {
                        client.setConnectTimeout(nf.isShutdownFailing ? 200 : 10_000);
                        nf.hook = () -> {
                            try {
                                client.closeTraffic();
                                Assert.assertFalse(failure, nf.isShutdownFailing);
                            } catch (IllegalStateException e) {
                                Assert.assertTrue(failure, nf.isShutdownFailing);
                            }
                        };
                        final int port = failure.equals("could not connect") ? 1 : silent.getLocalPort();
                        try {
                            client.connect("127.0.0.1", port);
                            Assert.fail(failure + ": connect() must fail");
                        } catch (HttpClientException e) {
                            Assert.assertTrue(failure + ", got: " + e.getMessage(), e.getMessage().contains(failure));
                        }
                        Assert.assertEquals(failure, 1, nf.shutdowns.get());
                        Assert.assertEquals(failure, 0, nf.openAddrInfos.get());
                        Assert.assertEquals(failure, 0, nf.openSockets.get());

                        nf.hook = null;
                        assertTrafficClosed(failure, client, port);
                    }
                }
            }
        });
    }

    @Test(timeout = 30_000L)
    public void testWebSocketClientDisconnectAllowsReconnectAfterCloseTraffic() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch firstRequestReceived = new CountDownLatch(1);
            CountDownLatch secondRequestReceived = new CountDownLatch(1);
            CountDownLatch releasePeer1 = new CountDownLatch(1);
            CountDownLatch releasePeer2 = new CountDownLatch(1);

            Thread serverThread = null;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = listener.getLocalPort();

                serverThread = new Thread(() -> {
                    try {
                        try (java.net.Socket peer1 = listener.accept()) {
                            readHttpRequestHeaders(peer1.getInputStream());
                            firstRequestReceived.countDown();
                            releasePeer1.await(15, TimeUnit.SECONDS);
                        }
                        try (java.net.Socket peer2 = listener.accept()) {
                            readHttpRequestHeaders(peer2.getInputStream());
                            secondRequestReceived.countDown();
                            releasePeer2.await(15, TimeUnit.SECONDS);
                        }
                    } catch (Throwable ignored) {
                    }
                }, "ws-reconnect-silent-peer");
                serverThread.setDaemon(true);
                serverThread.start();

                WebSocketClient client = WebSocketClientFactory.newPlainTextInstance();
                Thread waiter1 = null;
                Thread waiter2 = null;
                try {
                    client.connect("127.0.0.1", port);
                    AtomicReference<Throwable> fail1 = new AtomicReference<>();
                    waiter1 = new Thread(() -> {
                        try {
                            client.upgrade("/write/v4", 10_000, null);
                        } catch (Throwable t) {
                            fail1.set(t);
                        }
                    }, "ws-reconnect-waiter-1");
                    waiter1.setDaemon(true);
                    waiter1.start();

                    Assert.assertTrue(firstRequestReceived.await(5, TimeUnit.SECONDS));
                    Thread.sleep(50L);
                    client.closeTraffic();
                    waiter1.join(3_000L);
                    Assert.assertFalse("first closeTraffic() must wake waiter1", waiter1.isAlive());
                    Assert.assertTrue(fail1.get() instanceof HttpClientException);
                    Assert.assertFalse(((HttpClientException) fail1.get()).isTimeout());
                    releasePeer1.countDown();

                    // Disconnect and reconnect the same client instance; cancellation state must reset cleanly.
                    client.disconnect();
                    client.connect("127.0.0.1", port);
                    AtomicReference<Throwable> fail2 = new AtomicReference<>();
                    waiter2 = new Thread(() -> {
                        try {
                            client.upgrade("/write/v4", 10_000, null);
                        } catch (Throwable t) {
                            fail2.set(t);
                        }
                    }, "ws-reconnect-waiter-2");
                    waiter2.setDaemon(true);
                    waiter2.start();

                    Assert.assertTrue("second connection must send upgrade request without stale cancel",
                            secondRequestReceived.await(5, TimeUnit.SECONDS));
                    Thread.sleep(50L);
                    Assert.assertTrue("reconnected upgrade wait must remain parked until cancelled", waiter2.isAlive());

                    long cancelStartNanos = System.nanoTime();
                    client.closeTraffic();
                    waiter2.join(3_000L);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStartNanos);
                    Assert.assertFalse("second closeTraffic() must wake waiter2", waiter2.isAlive());
                    Assert.assertTrue("second cancellation took too long: " + elapsedMs + "ms", elapsedMs < 3_000L);
                    Assert.assertTrue(fail2.get() instanceof HttpClientException);
                    Assert.assertFalse(((HttpClientException) fail2.get()).isTimeout());
                } finally {
                    releasePeer1.countDown();
                    releasePeer2.countDown();
                    try {
                        client.closeTraffic();
                    } catch (Throwable ignored) {
                    }
                    if (waiter1 != null) {
                        waiter1.join(5_000L);
                    }
                    if (waiter2 != null) {
                        waiter2.join(5_000L);
                    }
                    if ((waiter1 == null || !waiter1.isAlive()) && (waiter2 == null || !waiter2.isAlive())) {
                        client.close();
                    }
                }
            } finally {
                releasePeer1.countDown();
                releasePeer2.countDown();
                if (serverThread != null) {
                    serverThread.join(5_000L);
                }
            }
        });
    }

    @Test(timeout = 30_000L)
    public void testWebSocketClientPreUpgradeCloseTrafficFailsPromptly() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch accepted = new CountDownLatch(1);
            CountDownLatch releasePeer = new CountDownLatch(1);

            Thread serverThread = null;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = listener.getLocalPort();

                serverThread = new Thread(() -> {
                    try (java.net.Socket peer = listener.accept()) {
                        accepted.countDown();
                        releasePeer.await(15, TimeUnit.SECONDS);
                    } catch (Throwable ignored) {
                    }
                }, "ws-pre-upgrade-silent-peer");
                serverThread.setDaemon(true);
                serverThread.start();

                try (WebSocketClient client = WebSocketClientFactory.newPlainTextInstance()) {
                    client.connect("127.0.0.1", port);
                    Assert.assertTrue(accepted.await(5, TimeUnit.SECONDS));

                    // Shut down traffic BEFORE upgrade() runs.
                    client.closeTraffic();

                    long startNanos = System.nanoTime();
                    try {
                        client.upgrade("/write/v4", 10_000, null);
                        Assert.fail("upgrade after closeTraffic() must fail");
                    } catch (HttpClientException expected) {
                        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                        Assert.assertFalse("pre-upgrade closeTraffic() must not time out", expected.isTimeout());
                        Assert.assertTrue("pre-upgrade closeTraffic() must fail promptly, took " + elapsedMs + "ms",
                                elapsedMs < 3_000L);
                    }
                }
            } finally {
                releasePeer.countDown();
                if (serverThread != null) {
                    serverThread.join(5_000L);
                }
            }
        });
    }

    @Test(timeout = 30_000L)
    public void testWebSocketClientUpgradeWaitWakesOnCloseTraffic() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            CountDownLatch requestReceived = new CountDownLatch(1);
            CountDownLatch releasePeer = new CountDownLatch(1);
            AtomicBoolean upgradeDone = new AtomicBoolean();
            AtomicReference<Throwable> upgradeFailure = new AtomicReference<>();

            Thread serverThread = null;
            try (ServerSocket listener = new ServerSocket()) {
                listener.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = listener.getLocalPort();

                serverThread = new Thread(() -> {
                    try (java.net.Socket peer = listener.accept()) {
                        readHttpRequestHeaders(peer.getInputStream());
                        requestReceived.countDown();
                        releasePeer.await(15, TimeUnit.SECONDS);
                    } catch (Throwable ignored) {
                    }
                }, "ws-upgrade-silent-peer");
                serverThread.setDaemon(true);
                serverThread.start();

                WebSocketClient client = WebSocketClientFactory.newPlainTextInstance();
                Thread waiter = null;
                try {
                    client.connect("127.0.0.1", port);
                    waiter = new Thread(() -> {
                        try {
                            client.upgrade("/write/v4", 10_000, null);
                        } catch (Throwable t) {
                            upgradeFailure.set(t);
                        } finally {
                            upgradeDone.set(true);
                        }
                    }, "ws-upgrade-waiter");
                    waiter.setDaemon(true);
                    waiter.start();

                    Assert.assertTrue("silent peer did not receive HTTP upgrade request",
                            requestReceived.await(5, TimeUnit.SECONDS));
                    Thread.sleep(50L);
                    Assert.assertFalse("silent peer unexpectedly finished upgrade", upgradeDone.get());

                    long cancelStartNanos = System.nanoTime();
                    client.closeTraffic();

                    waiter.join(3_000L);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cancelStartNanos);
                    Assert.assertFalse("closeTraffic() did not wake WebSocket upgrade read wait promptly",
                            waiter.isAlive());
                    Assert.assertTrue("upgrade cancellation took too long: " + elapsedMs + "ms",
                            elapsedMs < 3_000L);
                    Throwable thrown = upgradeFailure.get();
                    Assert.assertTrue("expected HttpClientException, got: " + thrown,
                            thrown instanceof HttpClientException);
                    Assert.assertFalse("upgrade must fail via cancellation, not timeout",
                            ((HttpClientException) thrown).isTimeout());
                } finally {
                    releasePeer.countDown();
                    try {
                        client.closeTraffic();
                    } catch (Throwable ignored) {
                    }
                    if (waiter != null) {
                        waiter.join(5_000L);
                    }
                    if (waiter == null || !waiter.isAlive()) {
                        client.close();
                    }
                }
            } finally {
                releasePeer.countDown();
                if (serverThread != null) {
                    serverThread.join(5_000L);
                }
            }
        });
    }

    private static void readHttpRequestHeaders(InputStream in) throws Exception {
        int state = 0;
        while (state < 4) {
            int b = in.read();
            if (b < 0) {
                return;
            }
            if ((state == 0 && b == '\r')
                    || (state == 1 && b == '\n')
                    || (state == 2 && b == '\r')
                    || (state == 3 && b == '\n')) {
                state++;
            } else {
                state = (b == '\r') ? 1 : 0;
            }
        }
    }

    private static void assertTrafficClosed(String message, WebSocketClient client, int port) {
        try {
            client.connect("127.0.0.1", port);
        } catch (HttpClientException e) {
            Assert.assertEquals(message, "socket traffic closed", e.getMessage());
            Assert.assertFalse(message, e.isTimeout());
            return;
        }
        Assert.fail(message + ": connect() must fail");
    }

    private static void assertTrafficClosedRetainsFdAndCloseReleases(
            Socket socket,
            CloseRecordingNetworkFacade nf,
            int retainedFd
    ) {
        Assert.assertEquals("traffic cancellation must retain fd ownership", retainedFd, socket.getFd());
        Assert.assertFalse("traffic cancellation must not perform full close", socket.isClosed());
        Assert.assertEquals("traffic cancellation must not close the fd", 0, nf.closeCount);
        Assert.assertTrue("shutdown must leave the descriptor allocated", NF.getSndBuf(retainedFd) > 0);

        socket.close();
        Assert.assertTrue("full close must release the retained fd", socket.isClosed());
        // Check the OS close result rather than probing the fd afterwards: on Windows,
        // getsockopt() still succeeds on a never-connected socket closed with CloseHandle().
        Assert.assertEquals("full close must close the fd exactly once", 1, nf.closeCount);
        Assert.assertEquals("full close must close the retained fd", retainedFd, nf.lastClosedFd);
        Assert.assertEquals("OS close of the retained fd must succeed", 0, nf.lastCloseResult);
    }

    private static void assertUnsupported(Runnable operation) {
        try {
            operation.run();
            Assert.fail("expected unsupported traffic shutdown");
        } catch (UnsupportedOperationException expected) {
            // Expected compatibility behavior: no native or destructive fallback.
        }
    }

    private static boolean closeSocketAndJoinWaiter(Socket socket, Thread waiter) {
        if (waiter != null && waiter.isAlive()) {
            try {
                socket.closeTraffic();
            } catch (Throwable ignored) {
                // Full close below is the final wake-up fallback.
            }
        }
        try {
            socket.close();
        } finally {
            if (waiter != null) {
                try {
                    waiter.join(TimeUnit.SECONDS.toMillis(5));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        return waiter != null && waiter.isAlive();
    }

    private static int connectBlockingLoopbackSocket(int port) {
        long addrInfo = NF.getAddrInfo("127.0.0.1", port);
        Assert.assertNotEquals(-1L, addrInfo);
        int fd = -1;
        try {
            fd = NF.socketTcp(true);
            Assert.assertTrue("could not allocate client socket", fd >= 0);
            Assert.assertEquals(0, NF.connectAddrInfo(fd, addrInfo));
            int connectedFd = fd;
            fd = -1;
            return connectedFd;
        } finally {
            if (fd != -1) {
                NF.close(fd);
            }
            NF.freeAddrInfo(addrInfo);
        }
    }

}
