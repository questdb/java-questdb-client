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

#include <winsock2.h>
#include <ws2tcpip.h>
#include <mstcpip.h>
#include <stdint.h>
#include "../share/net.h"
#include "errno.h"

int get_int_sockopt(SOCKET fd, int level, int opt) {
    int value = 0;
    socklen_t len = sizeof(value);
    int result = getsockopt(fd, level, opt, (char *) &value, &len);
    if (result == SOCKET_ERROR) {
        SaveLastError();
        return result;
    }
    return value;
}

int set_int_sockopt(SOCKET fd, int level, int opt, DWORD value) {
    int result = setsockopt(fd, level, opt, (const char *) &value, sizeof(value));
    if (result == SOCKET_ERROR) {
        SaveLastError();
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_setKeepAlive0
        (JNIEnv *e, jclass cl, jint fd, jint idle_sec) {
    struct tcp_keepalive keepaliveParams;
    DWORD ret = 0;
    keepaliveParams.onoff = 1;
    keepaliveParams.keepaliveinterval = keepaliveParams.keepalivetime = idle_sec * 1000;
    if (WSAIoctl(fd, SIO_KEEPALIVE_VALS, &keepaliveParams, sizeof(keepaliveParams), NULL, 0, &ret, NULL, NULL) < 0) {
        SaveLastError();
        return -1;
    }
    return fd;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_socketTcp
        (JNIEnv *e, jclass cl, jboolean blocking) {
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s && !blocking) {
        u_long mode = 1;
        if (ioctlsocket(s, FIONBIO, &mode) != 0) {
            SaveLastError();
            closesocket(s);
            return -1;
        }
    } else {
        SaveLastError();
    }
    return (jint) s;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_getEWouldBlock
        (JNIEnv *e, jclass cl) {
    return EWOULDBLOCK;
}

JNIEXPORT jlong JNICALL Java_io_questdb_client_network_Net_sockaddr0
        (JNIEnv *e, jclass cl, jint address, jint port) {
    struct sockaddr_in *addr = calloc(1, sizeof(struct sockaddr_in));
    addr->sin_family = AF_INET;
    addr->sin_addr.s_addr = htonl((u_long) address);
    addr->sin_port = htons((u_short) port);
    return (jlong) addr;
}

JNIEXPORT jlong JNICALL Java_io_questdb_client_network_Net_getAddrInfo0
        (JNIEnv *e, jclass cl, jlong host, jint port) {
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo *addr = NULL;

    char _port[32];
    itoa(port, _port, 10);
    errno_t gai_err_code = getaddrinfo((const char *) host, (const char *) &_port, &hints, &addr);

    if (gai_err_code == 0) {
        return (jlong) addr;
    }

    SaveLastError();
    return -1;
}

JNIEXPORT void JNICALL Java_io_questdb_client_network_Net_freeSockAddr0
        (JNIEnv *e, jclass cl, jlong address) {
    if (address != 0) {
        free((void *) address);
    }
}

JNIEXPORT void JNICALL Java_io_questdb_client_network_Net_freeAddrInfo0
        (JNIEnv *e, jclass cl, jlong address) {
    if (address != 0) {
        freeaddrinfo((void *) address);
    }
}

JNIEXPORT jboolean JNICALL Java_io_questdb_client_network_Net_join
        (JNIEnv *e, jclass cl, jint fd, jint bindAddress, jint groupAddress) {
    struct ip_mreq_source imr;
    imr.imr_multiaddr.s_addr = htonl((u_long) groupAddress);
    imr.imr_sourceaddr.s_addr = 0;
    imr.imr_interface.s_addr = htonl((u_long) bindAddress);
    if (setsockopt((SOCKET) fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, (char *) &imr, sizeof(imr)) < 0) {
        SaveLastError();
        return FALSE;
    }
    return TRUE;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_connect
        (JNIEnv *e, jclass cl, jint fd, jlong sockAddr) {
    jint res = connect((SOCKET) fd, (const struct sockaddr *) sockAddr, sizeof(struct sockaddr));
    if (res < 0) {
        SaveLastError();
    }
    return res;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_connectAddrInfo
        (JNIEnv *e, jclass cl, jint fd, jlong lpAddrInfo) {
    struct addrinfo *addr = (struct addrinfo *) lpAddrInfo;
    jint res = connect((SOCKET) fd,
                        addr->ai_addr,
                        (int) addr->ai_addrlen
    );
    if (res < 0) {
        SaveLastError();
    }
    return res;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_connectAddrInfoTimeout
        (JNIEnv *e, jclass cl, jint fd, jlong lpAddrInfo, jint timeoutMillis) {
    struct addrinfo *addr = (struct addrinfo *) lpAddrInfo;
    SOCKET s = (SOCKET) fd;

    // Switch to non-blocking BEFORE connect so it returns immediately with
    // WSAEWOULDBLOCK instead of blocking on the OS connect timeout.
    u_long mode = 1;
    if (ioctlsocket(s, FIONBIO, &mode) != 0) {
        SaveLastError();
        return -1;
    }

    int res = connect(s, addr->ai_addr, (int) addr->ai_addrlen);
    if (res == 0) {
        return 0; // connected immediately (e.g. loopback)
    }
    if (WSAGetLastError() != WSAEWOULDBLOCK) {
        SaveLastError();
        return -1;
    }

    fd_set writefds, exceptfds;
    FD_ZERO(&writefds);
    FD_ZERO(&exceptfds);
    FD_SET(s, &writefds);
    FD_SET(s, &exceptfds);

    struct timeval tv;
    tv.tv_sec = timeoutMillis / 1000;
    tv.tv_usec = (timeoutMillis % 1000) * 1000;

    // Winsock signals a failed non-blocking connect via the exception set.
    int sel = select(0, NULL, &writefds, &exceptfds, &tv);
    if (sel == 0) {
        WSASetLastError(WSAETIMEDOUT);
        SaveLastError();
        return com_questdb_network_Net_ECONNTIMEOUT;
    }
    if (sel == SOCKET_ERROR) {
        SaveLastError();
        return -1;
    }

    int so_error = 0;
    int len = sizeof(so_error);
    if (FD_ISSET(s, &exceptfds) || !FD_ISSET(s, &writefds)) {
        getsockopt(s, SOL_SOCKET, SO_ERROR, (char *) &so_error, &len);
        WSASetLastError(so_error != 0 ? so_error : WSAECONNREFUSED);
        SaveLastError();
        return -1;
    }
    if (getsockopt(s, SOL_SOCKET, SO_ERROR, (char *) &so_error, &len) == 0 && so_error != 0) {
        WSASetLastError(so_error);
        SaveLastError();
        return -1;
    }
    return 0;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_configureNonBlocking
        (JNIEnv *e, jclass cl, jint fd) {
    u_long mode = 1;
    jint res = ioctlsocket((SOCKET) fd, FIONBIO, &mode);
    if (res < 0) {
        SaveLastError();
    }
    return res;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_close0
        (JNIEnv *e, jclass cl, jint fd) {
    // CloseHandle() would leave Winsock's state for the handle value behind, and
    // Windows reuses handle values.
    if (closesocket((SOCKET) fd) == SOCKET_ERROR) {
        SaveLastError();
        return -1;
    }
    return 0;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_shutdown
        (JNIEnv *e, jclass cl, jint fd) {
    // Shut down before cancelling pending I/O so a concurrent recv() cannot
    // miss CancelIoEx() and then park before shutdown() takes effect. Any
    // recv()/send() starting after shutdown() fails immediately with
    // WSAESHUTDOWN, and CancelIoEx() then wakes any blocking operation already
    // in progress (which Winsock shutdown() alone does not unblock). Ordering
    // shutdown() first also avoids calling CancelIoEx() on an invalid or
    // non-socket handle.
    const int result = shutdown((SOCKET) fd, SD_BOTH);
    int not_connected = 0;
    if (result == SOCKET_ERROR) {
        const int error = WSAGetLastError();
        // Treat already-disconnected, unconnected, or reset sockets as shut
        // down, and still cancel any pending I/O on the valid socket handle
        // (for example, an in-flight blocking connect() where shutdown()
        // returns WSAENOTCONN, or a repeat shutdown() returning WSAESHUTDOWN).
        if (error == WSAENOTCONN) {
            not_connected = 1;
        } else if (error != WSAECONNRESET
                && error != WSAECONNABORTED
                && error != WSAESHUTDOWN
                && error != WSAENETRESET) {
            WSASetLastError(error);
            SaveLastError();
            return -1;
        }
    }
    // CancelIoEx does not close the socket, so the descriptor stays allocated
    // and the fd cannot be reused underneath the worker before close()
    // releases it. A FALSE return with ERROR_NOT_FOUND (nothing was pending)
    // is expected here and deliberately ignored.
    CancelIoEx((HANDLE) (SOCKET) fd, NULL);
    if (not_connected) {
        // If an in-flight connect() completed between the initial shutdown()
        // (WSAENOTCONN) and CancelIoEx(), CancelIoEx() had no connect IRP left
        // to cancel and the socket is now connected without SD_BOTH applied.
        // Re-issue shutdown() on the validated socket handle and cancel any I/O
        // that started immediately after connect() returned.
        if (shutdown((SOCKET) fd, SD_BOTH) == 0) {
            CancelIoEx((HANDLE) (SOCKET) fd, NULL);
        }
    }
    return 0;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_recv
        (JNIEnv *e, jclass cl, jint fd, jlong addr, jint len) {
    const int n = recv((SOCKET) fd, (char *) addr, len, 0);
    if (n > 0) {
        return n;
    }

    if (n == 0) {
        return com_questdb_network_Net_EOTHERDISCONNECT;
    }

    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        return com_questdb_network_Net_ERETRY;
    }

    SaveLastError();
    return com_questdb_network_Net_EOTHERDISCONNECT;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_peek
        (JNIEnv *e, jclass cl, jint fd, jlong addr, jint len) {
    const int n = recv((SOCKET) fd, (char *) addr, len, MSG_PEEK);
    if (n > 0) {
        return n;
    }

    if (n == 0) {
        return com_questdb_network_Net_EOTHERDISCONNECT;
    }

    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        return com_questdb_network_Net_ERETRY;
    }

    SaveLastError();
    return com_questdb_network_Net_EOTHERDISCONNECT;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_send
        (JNIEnv *e, jclass cl, jint fd, jlong addr, jint len) {
    const int n = send((SOCKET) fd, (const char *) addr, len, 0);
    if (n > -1) {
        return n;
    }

    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        return com_questdb_network_Net_ERETRY;
    }

    SaveLastError();
    return com_questdb_network_Net_EOTHERDISCONNECT;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_setSndBuf
        (JNIEnv *e, jclass cl, jint fd, jint size) {
    return set_int_sockopt((SOCKET) fd, SOL_SOCKET, SO_SNDBUF, size);
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_getEwouldblock
        (JNIEnv *e, jclass cl) {
    return WSAEWOULDBLOCK;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_getSndBuf
        (JNIEnv *e, jclass cl, jint fd) {
    return get_int_sockopt((SOCKET) fd, SOL_SOCKET, SO_SNDBUF);
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_setTcpNoDelay
        (JNIEnv *e, jclass cl, jint fd, jboolean noDelay) {
    return set_int_sockopt((SOCKET) fd, IPPROTO_TCP, TCP_NODELAY, noDelay);
}

// The doorbell is a manual-reset kernel Event (kernel handles fit in 32 bits
// on 64-bit Windows). The wait is WSAEventSelect + WaitForMultipleObjects,
// because WSAPoll cannot wait on anything that is not a socket.
JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_doorbellCreate
        (JNIEnv *e, jclass cl) {
    HANDLE h = CreateEvent(NULL, TRUE, FALSE, NULL);
    if (h == NULL) {
        SaveLastError();
        return -1;
    }
    return (jint) (uintptr_t) h;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_doorbellRing
        (JNIEnv *e, jclass cl, jint doorbell) {
    if (!SetEvent((HANDLE) (uintptr_t) (uint32_t) doorbell)) {
        SaveLastError();
        return -1;
    }
    return 0;
}

JNIEXPORT void JNICALL Java_io_questdb_client_network_Net_doorbellClose
        (JNIEnv *e, jclass cl, jint doorbell) {
    CloseHandle((HANDLE) (uintptr_t) (uint32_t) doorbell);
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_awaitReadableOrRing
        (JNIEnv *e, jclass cl, jint socketFd, jint doorbell, jint timeoutMillis) {
    WSAEVENT sockEvent = WSACreateEvent();
    if (sockEvent == WSA_INVALID_EVENT) {
        SaveLastError();
        return -1;
    }
    // FD_READ is recorded immediately when data is already pending, so this is
    // a level-triggered readability wait.
    if (WSAEventSelect((SOCKET) socketFd, sockEvent, FD_READ | FD_CLOSE) == SOCKET_ERROR) {
        SaveLastError();
        WSACloseEvent(sockEvent);
        return -1;
    }
    HANDLE handles[2] = {sockEvent, (HANDLE) (uintptr_t) (uint32_t) doorbell};
    DWORD r = WaitForMultipleObjects(2, handles, FALSE, timeoutMillis < 0 ? INFINITE : (DWORD) timeoutMillis);
    // Detach the event; the socket stays non-blocking, which it already was.
    WSAEventSelect((SOCKET) socketFd, NULL, 0);
    WSACloseEvent(sockEvent);
    if (r == WAIT_TIMEOUT) {
        return 0;
    }
    if (r == WAIT_OBJECT_0 + 1) {
        // Consume the ring (manual-reset event).
        ResetEvent((HANDLE) (uintptr_t) (uint32_t) doorbell);
    }
    if (r == WAIT_FAILED) {
        SaveLastError();
        return -1;
    }
    return 1;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_socketUdp
        (JNIEnv *e, jclass cl) {
    SOCKET s = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (s == INVALID_SOCKET) {
        return -1;
    }

    u_long mode = 1;
    if (ioctlsocket(s, FIONBIO, &mode) != 0) {
        SaveLastError();
        closesocket(s);
        return -1;
    }
    return (jint) s;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_setMulticastInterface
        (JNIEnv *e, jclass cl, jint fd, jint ipv4address) {
    struct in_addr address;
    address.s_addr = htonl((u_long) ipv4address);
    int result = setsockopt((SOCKET) fd, IPPROTO_IP, IP_MULTICAST_IF, (const char *) &address, sizeof(address));
    if (result == SOCKET_ERROR) {
        SaveLastError();
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_setMulticastTtl
        (JNIEnv *e, jclass cl, jint fd, jint ttl) {
    DWORD lTTL = ttl;
    int result = setsockopt((SOCKET) fd, IPPROTO_IP, IP_MULTICAST_TTL, (char *) &lTTL, sizeof(lTTL));
    if (result == SOCKET_ERROR) {
        SaveLastError();
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_sendTo
        (JNIEnv *e, jclass cl, jint fd, jlong ptr, jint len, jlong sockaddr) {
    int result = sendto((SOCKET) fd, (const void *) ptr, len, 0, (const struct sockaddr *) sockaddr,
                        sizeof(struct sockaddr_in));
    if (result != len) {
        SaveLastError();
    }
    return result;
}

JNIEXPORT jint JNICALL Java_io_questdb_client_network_Net_sendToScatter
        (JNIEnv *e, jclass cl, jint fd, jlong segmentsPtr, jint segmentCount, jlong sockaddr) {
    if (segmentCount <= 0) {
        return 0;
    }

    // Stack-allocate for the common case (small segment count) to avoid
    // a heap allocation on every UDP send.
    #define STACK_BUF_COUNT 16
    WSABUF stack_buffers[STACK_BUF_COUNT];
    WSABUF *buffers;

    if (segmentCount <= STACK_BUF_COUNT) {
        buffers = stack_buffers;
    } else {
        buffers = calloc((size_t) segmentCount, sizeof(WSABUF));
        if (buffers == NULL) {
            WSASetLastError(WSA_NOT_ENOUGH_MEMORY);
            SaveLastError();
            return -1;
        }
    }

    const char *segment = (const char *) segmentsPtr;
    for (int i = 0; i < segmentCount; i++) {
        buffers[i].buf = (CHAR *) (uintptr_t) (*(const jlong *) segment);
        buffers[i].len = (ULONG) (*(const jlong *) (segment + 8));
        segment += 16;
    }

    DWORD bytesSent = 0;
    int result = WSASendTo(
            (SOCKET) fd,
            buffers,
            (DWORD) segmentCount,
            &bytesSent,
            0,
            (const struct sockaddr *) sockaddr,
            sizeof(struct sockaddr_in),
            NULL,
            NULL
    );
    if (buffers != stack_buffers) {
        free(buffers);
    }

    if (result == SOCKET_ERROR) {
        SaveLastError();
        return -1;
    }
    return (jint) bytesSent;
    #undef STACK_BUF_COUNT
}
