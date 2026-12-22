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

package io.questdb.client.network;

import io.questdb.client.std.Files;
import io.questdb.client.std.Os;
import io.questdb.client.std.str.CharSink;
import io.questdb.client.std.str.DirectUtf8Sequence;
import io.questdb.client.std.str.DirectUtf8Sink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

public final class Net {

    // Sentinel returned by connectAddrInfoTimeout when the connect did not
    // complete within the supplied budget. Distinct from -1 (generic error) and
    // the disconnect codes so callers can flag a timeout without decoding errno.
    @SuppressWarnings("unused")
    public static final int CONNECT_TIMEOUT = -3;
    @SuppressWarnings("unused")
    public static final int EOTHERDISCONNECT = -2;
    @SuppressWarnings("unused")
    public static final int EPEERDISCONNECT = -1;
    @SuppressWarnings("unused")
    public static final int ERETRY = 0;
    @SuppressWarnings("unused")
    public static final int EWOULDBLOCK;
    @SuppressWarnings("unused")
    public static final long MMSGHDR_BUFFER_ADDRESS_OFFSET;
    @SuppressWarnings("unused")
    public static final long MMSGHDR_BUFFER_LENGTH_OFFSET;
    @SuppressWarnings("unused")
    public static final long MMSGHDR_SIZE;
    private static final AtomicInteger ADDR_INFO_COUNTER = new AtomicInteger();
    private static final Logger LOG = LoggerFactory.getLogger(Net.class);
    private static final AtomicInteger SOCK_ADDR_COUNTER = new AtomicInteger();
    // TCP KeepAlive not meant to be configurable. It's a last resort measure to disable/change keepalive if the default
    // value causes problems in some environments. If it does not cause problems then this option should be removed after a few releases.
    // It's not exposed as PropertyKey, because it would become a supported and hard to remove API.
    private static final int TCP_KEEPALIVE_SECONDS = Integer.getInteger("questdb.unsupported.tcp.keepalive.seconds", 30);

    private Net() {
    }

    public static void appendIP4(CharSink<?> sink, long ip) {
        sink.put((ip >> 24) & 0xff).putAscii('.')
                .put((ip >> 16) & 0xff).putAscii('.')
                .put((ip >> 8) & 0xff).putAscii('.')
                .put(ip & 0xff);
    }

    /**
     * Closes a socket. Windows needs closesocket() for that, so {@link io.questdb.client.std.Files#close}
     * must not close sockets, and this method must not close anything else on Windows.
     */
    public static int close(int fd) {
        return fd >= 0 ? close0(fd) : -1;
    }

    public static void configureKeepAlive(int fd) {
        if (TCP_KEEPALIVE_SECONDS < 0 || fd < 0) {
            return;
        }
        if (setKeepAlive0(fd, TCP_KEEPALIVE_SECONDS) < 0) {
            int errno = Os.errno();
            LOG.error("could not set tcp keepalive [fd={}, errno={}]", fd, errno);
        }
    }

    public static native int configureNonBlocking(int fd);

    public static native int connect(int fd, long sockaddr);

    public static native int connectAddrInfo(int fd, long lpAddrInfo);

    /**
     * Non-blocking connect bounded by {@code timeoutMillis}. Returns 0 on
     * success, {@link #CONNECT_TIMEOUT} on timeout, or -1 on failure (errno set,
     * readable via {@link io.questdb.client.std.Os#errno()}). The socket is left
     * non-blocking on success.
     */
    public static native int connectAddrInfoTimeout(int fd, long lpAddrInfo, int timeoutMillis);

    public static void freeAddrInfo(long pAddrInfo) {
        if (pAddrInfo != 0) {
            ADDR_INFO_COUNTER.decrementAndGet();
        }
        freeAddrInfo0(pAddrInfo);
    }

    public static void freeSockAddr(long sockaddr) {
        if (sockaddr != 0) {
            SOCK_ADDR_COUNTER.decrementAndGet();
        }
        freeSockAddr0(sockaddr);
    }

    public static long getAddrInfo(CharSequence host, int port) {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(host.length())) {
            sink.put(host);
            sink.putAny((byte) 0);
            return getAddrInfo(sink, port);
        }
    }

    public static native int getSndBuf(int fd);

    public static void init() {
        // no-op
    }

    public static native boolean join(int fd, int bindIPv4Address, int groupIPv4Address);

    public static native int peek(int fd, long ptr, int len);

    public static native int recv(int fd, long ptr, int len);

    public static native int send(int fd, long ptr, int len);

    public static native int sendTo(int fd, long ptr, int len, long sockaddr);

    public static native int sendToScatter(int fd, long segmentsPtr, int segmentCount, long sockaddr);

    public static native int setKeepAlive0(int fd, int seconds);

    public static native int setMulticastInterface(int fd, int ipv4address);

    public static native int setMulticastTtl(int fd, int ttl);

    public static native int setSndBuf(int fd, int size);

    public static native int setTcpNoDelay(int fd, boolean noDelay);

    public static native int shutdown(int fd);

    public static long sockaddr(int ipv4address, int port) {
        SOCK_ADDR_COUNTER.incrementAndGet();
        return sockaddr0(ipv4address, port);
    }

    public static native long sockaddr0(int ipv4address, int port);

    public static native int socketTcp(boolean blocking);

    public static native int socketUdp();

    /**
     * Doorbell for a thread blocked in {@link #awaitReadableOrRing}: an {@code eventfd}
     * on Linux, a kqueue {@code EVFILT_USER} on macOS/FreeBSD, a manual-reset
     * Event on Windows. Returns a non-negative handle, or -1 on failure (errno
     * set). Release with {@link #doorbellClose}, never with a socket close.
     */
    public static native int doorbellCreate();

    /**
     * Rings the doorbell; a repeat ring is a no-op. Returns 0, or -1 on failure.
     */
    public static native int doorbellRing(int doorbell);

    public static native void doorbellClose(int doorbell);

    /**
     * Blocks until {@code socketFd} is readable (or hung up), {@code doorbell}
     * rings, or {@code timeoutMillis} elapses (negative = no timeout). Returns
     * positive when ready, 0 on timeout or signal, -1 on error (errno set).
     * A ring that ended the wait is consumed by it, so a wait that ended on the
     * socket alone costs no extra syscall. Callers re-check their inputs after
     * every return.
     */
    public static native int awaitReadableOrRing(int socketFd, int doorbell, int timeoutMillis);

    private static native int close0(int fd);

    private static native void freeAddrInfo0(long pAddrInfo);

    private static native void freeSockAddr0(long sockaddr);

    private static long getAddrInfo(DirectUtf8Sequence host, int port) {
        return getAddrInfo(host.ptr(), port);
    }

    private static long getAddrInfo(long lpszHost, int port) {
        long addrInfo = getAddrInfo0(lpszHost, port);
        if (addrInfo != -1) {
            ADDR_INFO_COUNTER.incrementAndGet();
        }
        return addrInfo;
    }

    private static native long getAddrInfo0(long lpszHost, int port);

    private static native int getEwouldblock();

    private static native long getMsgHeaderBufferAddressOffset();

    private static native long getMsgHeaderBufferLengthOffset();

    private static native long getMsgHeaderSize();

    static {
        Os.init();
        EWOULDBLOCK = getEwouldblock();
        if (Os.isLinux()) {
            MMSGHDR_SIZE = getMsgHeaderSize();
            MMSGHDR_BUFFER_ADDRESS_OFFSET = getMsgHeaderBufferAddressOffset();
            MMSGHDR_BUFFER_LENGTH_OFFSET = getMsgHeaderBufferLengthOffset();
        } else {
            MMSGHDR_SIZE = -1L;
            MMSGHDR_BUFFER_ADDRESS_OFFSET = -1L;
            MMSGHDR_BUFFER_LENGTH_OFFSET = -1L;
        }
    }
}
