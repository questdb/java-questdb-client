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

import io.questdb.client.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Abstraction for plain and encrypted TCP sockets. Encrypted sockets use additional buffer
 * to accumulate messages, so they require extra calls to convert encrypted data to raw data.
 * <p>
 * {@link #close()} implementations must be idempotent. Also, supports object reuse after
 * closing via {@link #of(int)}.
 */
public interface Socket extends QuietCloseable {
    int WRITE_FLAG = 1;

    /**
     * Closes only the network traffic path so a concurrent blocking send or
     * receive returns. Implementations must retain any I/O buffers until the
     * owning worker has stopped and {@link #close()} performs full cleanup.
     * The compatibility default fails without touching implementation-owned
     * resources; custom sockets must override this method to opt in.
     */
    default void closeTraffic() {
        throw new UnsupportedOperationException("traffic shutdown is not supported by this socket");
    }

    /**
     * @return file descriptor associated with the socket.
     */
    int getFd();

    boolean isClosed();

    /**
     * Checks whether the remote peer has closed or broken this socket.
     *
     * @return true if the socket is closed or the peer closed the connection.
     */
    default boolean isPeerClosed() {
        return isClosed();
    }

    /**
     * Sets the file descriptor associated with the socket.
     * The socket owns the fd after this call.
     *
     * @param fd file descriptor
     */
    void of(int fd);

    /**
     * Receives plain data into the given buffer from the socket. On encrypted
     * sockets this call includes {@link #tlsIO(int)}, so an extra tlsIO()
     * call is not required.
     * <p>
     * If data from the socket doesn't fit into the provided buffer then part of the data stays in the
     * internal buffer and can be read with a subsequent call to this method.
     *
     * @param bufferPtr pointer to the buffer
     * @param bufferLen buffer length
     * @return recv() result; non-negative if there were no errors.
     */
    int recv(long bufferPtr, int bufferLen);

    /**
     * Sends plain data from the given buffer to the socket. On encrypted
     * sockets this call includes {@link #tlsIO(int)}, so an extra tlsIO()
     * call is not required.
     *
     * @param bufferPtr pointer to the buffer
     * @param bufferLen buffer length
     * @return send() result; non-negative if there were no errors.
     */
    int send(long bufferPtr, int bufferLen);

    /**
     * Starts a TLS session, if supported.
     * <p>
     * The server name is used for SNI and certificate validation for client connections. It has no effect
     * on server connections.
     *
     * @param peerName server name to use for SNI and certificate validation.
     * @param waiter   blocks until the socket is ready for the next handshake
     *                 read/write (bounded by the connect deadline), so the
     *                 handshake does not busy-spin on the non-blocking socket.
     * @throws TlsSessionInitFailedException if the call fails.
     */
    void startTlsSession(@Nullable CharSequence peerName, SocketReadinessWaiter waiter) throws TlsSessionInitFailedException;

    /**
     * @return true if the socket support TLS encryption; false otherwise.
     */
    boolean supportsTls();

    /**
     * True when a {@link #recv} call would make progress without the kernel:
     * input already read from the fd sits in user-space buffers (decrypted
     * plaintext, or a complete TLS record not yet unwrapped). A caller that is
     * about to block on fd readability must check this first; the kernel
     * cannot see those bytes.
     */
    default boolean hasBufferedInput() {
        return false;
    }

    /**
     * Reads or writes encrypted data to/from the internal buffer from/to
     * the socket. Can be called safely even if the socket doesn't
     * support TLS.
     *
     * @param readinessFlags socket readiness flags (see {@link #WRITE_FLAG}).
     * @return 0 if the call is successful; -1 if there was an error.
     */
    int tlsIO(int readinessFlags);

    /**
     * @return true if a {@link #tlsIO(int)} call should be made once
     * the socket becomes writable.
     */
    boolean wantsTlsWrite();
}
