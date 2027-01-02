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

package io.questdb.client;

import io.questdb.client.cutlass.auth.AuthUtils;
import io.questdb.client.cutlass.auth.TokenProviderRegistry;
import io.questdb.client.cutlass.auth.TokenProviderSpec;
import io.questdb.client.cutlass.line.AbstractLineTcpSender;
import io.questdb.client.cutlass.line.LineChannel;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.line.LineTcpSenderV1;
import io.questdb.client.cutlass.line.LineTcpSenderV2;
import io.questdb.client.cutlass.line.LineTcpSenderV3;
import io.questdb.client.cutlass.line.http.AbstractLineHttpSender;
import io.questdb.client.cutlass.line.tcp.DelegatingTlsChannel;
import io.questdb.client.cutlass.line.tcp.PlainTcpLineChannel;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpUdpSender;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.cutlass.qwp.client.sf.cursor.OrphanScanner;
import io.questdb.client.cutlass.qwp.client.sf.cursor.PersistedSymbolDict;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentBudget;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SlotLock;
import io.questdb.client.cutlass.qwp.client.sf.cursor.MmapSegmentCorruptionException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SfRecoveryException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SfSanitizedResidueException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.UnreplayableSlotException;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.impl.ConfStringParser;
import io.questdb.client.impl.ConfigErrorText;
import io.questdb.client.impl.ConfigString;
import io.questdb.client.impl.ConfigView;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.client.std.Chars;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.client.std.Files;
import io.questdb.client.std.FilesFacade;
import io.questdb.client.std.IntList;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.ObjList;
import io.questdb.client.std.bytes.DirectByteSlice;
import io.questdb.client.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import javax.security.auth.DestroyFailedException;
import java.io.Closeable;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Influx Line Protocol client to feed data to a remote QuestDB instance.
 * <p>
 * Use {@link #builder(Transport)} or {@link #fromConfig(CharSequence)} method to create a new instance.
 * <br>
 * How to use the Sender:
 * <ol>
 *     <li>Obtain an instance via {@link #builder(Transport)} or {@link #fromConfig(CharSequence)}</li>
 *     <li>Use {@link #table(CharSequence)} to select a table</li>
 *     <li>Use {@link #symbol(CharSequence, CharSequence)} to add all symbols. You must add symbols before adding other columns.</li>
 *     <li>Use {@link #stringColumn(CharSequence, CharSequence)}, {@link #longColumn(CharSequence, long)},
 *     {@link #doubleColumn(CharSequence, double)}, {@link #boolColumn(CharSequence, boolean)},
 *     {@link #timestampColumn(CharSequence, long, ChronoUnit)} to add remaining columns columns</li>
 *     <li>Use {@link #at(long, ChronoUnit)} (long)} to finish a row with an explicit timestamp.Alternatively, you can use
 *     {@link #atNow()} which will add a timestamp on a server.</li>
 *     <li>Optionally: You can use {@link #flush()} to send locally buffered data into a server</li>
 * </ol>
 * <p>
 * Sender implements the <code>java.io.Closeable</code> interface. Thus, you must call the {@link #close()} method
 * when you no longer need it.
 * <br>
 * Thread-safety: Sender is not thread-safe. Each thread-safe needs its own instance, or you have to implement
 * a mechanism for passing Sender instances among thread. An object pool could have this role.
 * <br>
 * This client supports both HTTP and TCP protocols. In most cases you should prefer HTTP protocol as it provides
 * stronger transactional guarantees and better feedback in case of errors.
 * <p>
 * Error handling: Most errors throw an instance of {@link LineSenderException}.
 * <p>
 * When an error occurs while sending data to a server, the Sender does NOT clear its internal buffers.
 * This allows you to retry sending the same data by calling {@link #flush()} again.
 * <br>
 * Recovery strategies:
 * - For transient errors (e.g., temporary network issues): Simply retry by calling {@link #flush()}
 * - For permanent errors (e.g., invalid data format): You have two options:
 *   1. Close the Sender and create a new instance, or
 *   2. Call {@link #reset()} to clear the internal buffers and start building a new row
 * <br>
 * Note: If the underlying error is permanent, retrying {@link #flush()} will fail again.
 * Use {@link #reset()} to discard the problematic data and continue with new data.
 * <br>
 * Note: WebSocket transport uses a terminal sender-level failure model after a
 * connection has been established. After a WebSocket send, ACK, or connection
 * failure, {@link #reset()} does not recover the sender; close it and create a
 * new one.
 *
 */
public interface Sender extends Closeable, ArraySender<Sender> {

    int PROTOCOL_VERSION_NOT_SET_EXPLICIT = -1;
    int PROTOCOL_VERSION_V1 = 1;
    int PROTOCOL_VERSION_V2 = 2;
    int PROTOCOL_VERSION_V3 = 3;

    /**
     * Create a Sender builder instance from a configuration string.
     * <br>
     * This allows using the configuration string as a template for creating a Sender builder instance and then
     * tune options which are not available in the configuration string. Configurations options specified in the
     * configuration string cannot be overridden via the builder methods.
     * <p>
     * <b>Example 1</b><br>
     * This example creates a Sender instance that connects to a QuestDB server over HTTP transport. The created Sender
     * will auto-flush data when number of buffered rows reaches 1000.
     * <code>http::addr=localhost:9000;auto_flush_rows=1000;</code>
     * <br>
     * <b>Example 2</b><br>
     * This example creates a Sender instance that connects to a QuestDB server over TCP transport.
     * <code>tcp::addr=localhost:9009;</code>
     * <p>
     * Refer to <a href="https://questdb.io/docs/reference/clients/overview/">QuestDB documentation</a> for a full list
     * of configuration options.
     *
     * @param configurationString configuration string
     * @return Sender instance
     * @see #fromEnv()
     * @see #builder(CharSequence)
     */
    static LineSenderBuilder builder(CharSequence configurationString) {
        return new LineSenderBuilder().fromConfig(configurationString);
    }

    /**
     * Create a Sender builder from a configuration string using a pre-constructed shared
     * {@link ManagedDiscoveryClient} (e.g. owned by {@code QuestDBImpl}'s {@code SharedDiscoveryHub}).
     * Skips redundant disk PEM loading during config parsing so pool growth and SF recovery remain
     * resilient across live discovery certificate rotations while still preserving effective
     * {@code tls_roots} fallback from {@code discovery_tls_roots}.
     */
    static LineSenderBuilder builder(CharSequence configurationString, ManagedDiscoveryClient sharedDiscoveryClient) {
        if (sharedDiscoveryClient == null) {
            return builder(configurationString);
        }
        return new LineSenderBuilder().fromConfig(configurationString, sharedDiscoveryClient, false);
    }

    /**
     * Construct a Builder object to create a new Sender instance with a specific transport.
     * <p>
     * HTTP transport is suitable for most use-cases. It provides stronger transactional guarantees and better feedback
     * in case of errors. The TCP transport is left for compatibility with older versions of QuestDB and for use-cases
     * where HTTP transport is not suitable, when communicating with a QuestDB server over a high-latency network.
     *
     * @param transport transport to use
     * @return Builder object to create a new Sender instance.
     */
    static LineSenderBuilder builder(Transport transport) {
        int protocol;
        switch (transport) {
            case HTTP:
                protocol = LineSenderBuilder.PROTOCOL_HTTP;
                break;
            case TCP:
                protocol = LineSenderBuilder.PROTOCOL_TCP;
                break;
            case UDP:
                protocol = LineSenderBuilder.PROTOCOL_UDP;
                break;
            case WEBSOCKET:
                protocol = LineSenderBuilder.PROTOCOL_WEBSOCKET;
                break;
            default:
                throw new IllegalArgumentException("unknown transport: " + transport);
        }
        return new LineSenderBuilder(protocol);
    }

    /**
     * Create a Sender instance from a configuration string.
     * <br>
     * Configuration string fully describes Sender configuration.
     * <p>
     * <b>Example 1</b><br>
     * This example creates a Sender instance that connects to a QuestDB server over HTTP transport. The created Sender
     * will auto-flush data when number of buffered rows reaches 1000.
     * <code>http::addr=localhost:9000;auto_flush_rows=1000;</code>
     * <br>
     * <b>Example 2</b><br>
     * This example creates a Sender instance that connects to a QuestDB server over TCP transport.
     * <code>tcp::addr=localhost:9009;</code>
     * <p>
     * Refer to <a href="https://questdb.io/docs/reference/clients/overview/">QuestDB documentation</a> for a full list
     * of configuration options.
     *
     * @param configurationString configuration string
     * @return Sender instance
     * @see #fromEnv()
     * @see #builder(CharSequence)
     */
    static Sender fromConfig(CharSequence configurationString) {
        return builder(configurationString).build();
    }

    /**
     * Create a new Sender instance described by a configuration string available as an environment variable.
     * <br>
     * It obtains a string from an environment variable <code>QDB_CLIENT_CONF</code> and then calls
     * {@link #fromConfig(CharSequence)}.
     * <br>
     * This is a convenience method suitable for Cloud environments.
     * <br>
     * <b>Example</b><br>
     * 1. Export a configuration string as an environment variable:
     * <pre>{@code export QDB_CLIENT_CONF="http::addr=localhost:9000;auto_flush_rows=100;"}</pre>
     * 2. Create and use a Sender:
     * <pre>{@code
     * try (Sender sender = Sender.fromEnv()) {
     *  for (int i = 0; i < 1000; i++) {
     *    sender.table("my_table").longColumn("value", i).atNow();
     *  }
     * }
     * }</pre>
     *
     * @return Sender instance
     * @see #fromConfig(CharSequence)
     */
    static Sender fromEnv() {
        String configString = System.getenv("QDB_CLIENT_CONF");
        if (Chars.isBlank(configString)) {
            throw new LineSenderException("QDB_CLIENT_CONF environment variable is not set");
        }
        return fromConfig(configString);
    }

    /**
     * Finalize the current row and assign an explicit timestamp.
     * After calling this method you can start a new row by calling {@link #table(CharSequence)} again.
     *
     * @param timestamp timestamp value since epoch
     * @param unit      timestamp unit
     */
    void at(long timestamp, ChronoUnit unit);

    /**
     * Finalize the current row and assign an explicit timestamp.
     * After calling this method you can start a new row by calling {@link #table(CharSequence)} again.
     *
     * @param timestamp timestamp value
     */
    void at(Instant timestamp);

    /**
     * Finalize the current row and let QuestDB server assign a timestamp. If you need to set timestamp
     * explicitly then see {@link #at(long, ChronoUnit)}.
     * <br>
     * After calling this method you can start a new row by calling {@link #table(CharSequence)} again.
     */
    void atNow();

    /**
     * Block until the server has acknowledged every frame up to {@code targetFsn},
     * or until {@code timeoutMillis} elapses. Pair with {@link #flushAndGetSequence()}
     * to obtain {@code targetFsn} for a specific flush.
     * <br>
     * When {@code request_durable_ack=on} (Enterprise primary replication), {@code targetFsn}
     * advances after durable upload to object storage, not on the ordinary commit ACK.
     * <br>
     * Only the WebSocket QWP transport tracks frame sequence numbers. On other transports
     * (HTTP, TCP, UDP) the call returns immediately: {@code true} when {@code targetFsn < 0}
     * (nothing to wait for), {@code false} otherwise.
     *
     * @param targetFsn     FSN to wait for; typically the return value of {@link #flushAndGetSequence()}
     * @param timeoutMillis upper bound on the wait; {@code <= 0} returns the current state without blocking
     * @return {@code true} if the server has acknowledged up to {@code targetFsn} on return, {@code false} on timeout
     * @throws LineSenderException if the transport has latched a terminal error
     */
    default boolean awaitAckedFsn(long targetFsn, long timeoutMillis) {
        return targetFsn < 0L;
    }

    /**
     * Add a BINARY column value as a byte array. The bytes are written verbatim
     * with no encoding or transformation. To mark the value NULL, do not call
     * this method for the current row (the null bitmap path).
     * <p>
     * A {@code null} array reference is rejected to keep the NULL contract
     * explicit; use the null bitmap instead. An empty array is accepted on the
     * wire, but QuestDB's BINARY storage uses the same NULL sentinel for
     * zero-length and absent values, so an empty payload round-trips as NULL
     * on read.
     *
     * @param name  name of the column
     * @param value the bytes to write; must not be null
     * @return this instance for method chaining
     * @throws LineSenderException if {@code value} is null or the configured
     *                             protocol version does not support BINARY
     */
    default Sender binaryColumn(CharSequence name, byte[] value) {
        throw new LineSenderException("current protocol version does not support binary");
    }

    /**
     * Add a BINARY column value from off-heap memory. The bytes at {@code [ptr,
     * ptr + len)} are copied verbatim into the sender's buffer; the caller's
     * memory only needs to stay valid for the duration of this call.
     * <p>
     * {@code len} must be in {@code [0, Integer.MAX_VALUE]} (BINARY's wire
     * offset entries are uint32). {@code ptr} must be non-zero when
     * {@code len > 0}. To mark the value NULL, omit the column from the row.
     * QuestDB's BINARY storage uses the same sentinel for empty and absent
     * values, so {@code len == 0} round-trips as NULL on read.
     *
     * @param name name of the column
     * @param ptr  native address of the first byte
     * @param len  number of bytes to copy, 0..{@link Integer#MAX_VALUE}
     * @return this instance for method chaining
     * @throws LineSenderException on bad arguments or if the configured
     *                             protocol version does not support BINARY
     */
    default Sender binaryColumn(CharSequence name, long ptr, long len) {
        throw new LineSenderException("current protocol version does not support binary");
    }

    /**
     * Add a BINARY column value from a {@link DirectByteSlice} view over
     * off-heap memory. Equivalent to {@link #binaryColumn(CharSequence, long,
     * long)} with the slice's {@code ptr()} and {@code size()}; the slice is
     * not retained after the call returns.
     *
     * @param name  name of the column
     * @param slice byte slice; must not be null
     * @return this instance for method chaining
     * @throws LineSenderException if {@code slice} is null or the configured
     *                             protocol version does not support BINARY
     */
    default Sender binaryColumn(CharSequence name, DirectByteSlice slice) {
        if (slice == null) {
            throw new LineSenderException(
                    "BINARY slice cannot be null; mark the row null via the null bitmap instead");
        }
        return binaryColumn(name, slice.ptr(), slice.size());
    }

    /**
     * Add a column with a boolean value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    Sender boolColumn(CharSequence name, boolean value);

    /**
     * Returns a direct view of the current sender's internal not flush data.
     * <p>
     * The returned {@link DirectByteSlice} provides borrowed access to the raw byte buffer
     * that hasn't been flush yet.
     * </p>
     *
     * @return a read-only view of the pending transmission data buffer
     */
    DirectByteSlice bufferView();

    /**
     * Add a column with a single-byte signed integer value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support BYTE
     */
    default Sender byteColumn(CharSequence name, byte value) {
        throw new LineSenderException("current protocol version does not support byte");
    }

    /**
     * Cancel the current row. This method is useful when you want to discard a row that you started, but
     * you don't want to send it to a server.
     * <br>
     * After calling this method you can start a new row by calling {@link #table(CharSequence)} again.
     * <br>
     * This is only used when communicating over HTTP transport, and it's illegal to call this method when
     * communicating over TCP transport.
     */
    void cancelRow();

    /**
     * Add a column with a 16-bit Java {@code char} value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support CHAR
     */
    default Sender charColumn(CharSequence name, char value) {
        throw new LineSenderException("current protocol version does not support char");
    }

    /**
     * Close this Sender.
     * <br>
     * This must be called before dereferencing Sender, otherwise resources might leak.
     * Upon returning from this method the Sender is closed and cannot be used anymore.
     * Close method is idempotent, calling this method multiple times has no effect.
     * Calling any other on a closed Sender will throw {@link LineSenderException}
     * <br>
     */
    @Override
    void close();

    /**
     * Add a column with a Decimal256 value serialized using the binary format.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    default Sender decimalColumn(CharSequence name, Decimal256 value) {
        throw new LineSenderException("current protocol version does not support decimal");
    }

    /**
     * Add a column with a Decimal128 value serialized using the binary format.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    default Sender decimalColumn(CharSequence name, Decimal128 value) {
        throw new LineSenderException("current protocol version does not support decimal");
    }

    /**
     * Add a column with a Decimal64 value serialized using the binary format.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    default Sender decimalColumn(CharSequence name, Decimal64 value) {
        throw new LineSenderException("current protocol version does not support decimal");
    }

    /**
     * Add a column with a Decimal value serialized using the text format.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    default Sender decimalColumn(CharSequence name, CharSequence value) {
        throw new LineSenderException("current protocol version does not support decimal");
    }

    /**
     * Add a column with a floating point value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    Sender doubleColumn(CharSequence name, double value);

    /**
     * Convenience: flush every buffered row and block until the server has
     * acknowledged the resulting frame, or until {@code timeoutMillis} elapses.
     * <br>
     * The default implementation is equivalent to
     * {@code awaitAckedFsn(flushAndGetSequence(), timeoutMillis)},
     * which is the same shape as the implicit drain {@link #close()} runs --
     * with the caller controlling the timeout per call-site rather than
     * relying on the builder-time {@code close_flush_timeout_millis}.
     * <br>
     * <b>Note:</b> Implementations that support frame-level acknowledgements
     * (e.g. WebSocket QWP) may override this method with <i>watermark
     * semantics</i>: flushing first, then waiting for the current global
     * published FSN rather than the per-call value from
     * {@code flushAndGetSequence()}. This ensures that {@code drain()} after
     * a previous publish with unacknowledged frames still blocks until those
     * frames are acknowledged, even when the current flush publishes nothing.
     * <br>
     * Returns immediately on transports that do not track frame sequence
     * numbers ({@code HTTP}, {@code TCP}, {@code UDP}): the flush still
     * happens, the wait is a no-op, and the return value is {@code true}.
     *
     * @param timeoutMillis upper bound on the wait; {@code <= 0} returns the
     *                      current state without blocking (the flush still
     *                      happens before the check), and {@code Long.MAX_VALUE}
     *                      waits without a limit
     * @return {@code true} if the server has acknowledged every published
     *         frame on return, {@code false} on timeout
     * @throws LineSenderException if the transport has latched a terminal error
     */
    default boolean drain(long timeoutMillis) {
        return awaitAckedFsn(flushAndGetSequence(), timeoutMillis);
    }

    /**
     * Add a column with a 32-bit floating point value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support FLOAT
     */
    default Sender floatColumn(CharSequence name, float value) {
        throw new LineSenderException("current protocol version does not support float");
    }

    /**
     * Force flushing internal buffers to a server.
     * <br>
     * You should also call this method when you expect a period of quiescence during which no data will be written.
     * Otherwise, previously buffered data would not be sent to a server.
     * <br>
     * This method is also useful when you need a fine control over Sender batching behaviour. Buffer flushing reduces
     * the batching effect. This means it can lower the overall throughput, as each batch has a certain fixed cost
     * component, but it can decrease maximum latency as messages spend less time waiting in buffers and waiting for
     * automatic flush.
     *
     * @see LineSenderBuilder#bufferCapacity(int)
     * @see LineSenderBuilder#maxBufferCapacity(int)
     * @see LineSenderBuilder#autoFlushRows(int)
     */
    void flush();

    /**
     * Same as {@link #flush()} but returns the highest frame sequence number (FSN) the
     * call published. Producer-side correlation handle: log
     * {@code (returnedFsn, domainContext)} alongside the data, then join to the
     * {@link SenderError#getFromFsn()} / {@link SenderError#getToFsn()} span when an
     * async error is delivered, or pass it to {@link #awaitAckedFsn(long, long)} for
     * a bounded blocking wait.
     * <br>
     * FSNs are scoped to this sender instance. On the WebSocket transport a
     * symbol-dictionary recycle keeps the sequence increasing for the life of
     * the sender, but the offset it applies lives in memory only: a sender that
     * restarts on the same store-and-forward slot numbers from the slot's
     * on-disk state and does not continue the closed process's sequence. Join a
     * {@link SenderError} span to the log of the sender instance that reported
     * it, not to a previous process's.
     * <br>
     * Returns {@code -1} when nothing was published by this call, and on transports that
     * do not track frame sequence numbers (HTTP, TCP, UDP).
     *
     * @return highest FSN published by this call, or {@code -1} if no data was published
     *         or the transport does not expose FSNs
     * @throws LineSenderException under the same conditions as {@link #flush()}
     */
    default long flushAndGetSequence() {
        flush();
        return -1L;
    }

    /**
     * Add a GEOHASH column value from pre-packed bits and an explicit bit precision.
     * <p>
     * The {@code bits} long carries the geohash in its low {@code precisionBits} bits;
     * higher bits are masked off and never reach the wire. {@code precisionBits} must
     * be in {@code [1, 60]}, matching {@code GEOHASH(Nb)} on the server.
     * <p>
     * Precision is locked the first time a value is added to the column: subsequent
     * rows must use the same precision or a {@link LineSenderException} is thrown.
     * To mark the value NULL, do not call this method for the current row.
     * In schema-aware mode, the server column must be a GEOHASH with exactly the
     * same precision, STRING, or VARCHAR. Text targets receive a binary string
     * containing exactly {@code precisionBits} characters. Legacy mode keeps the
     * native GEOHASH wire representation and server-side conversion behavior.
     *
     * @param name          name of the column
     * @param bits          packed geohash; low {@code precisionBits} bits significant
     * @param precisionBits number of significant bits, 1..60
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support
     *                             GEOHASH, {@code precisionBits} is out of range, or
     *                             the precision does not match the column's previously
     *                             locked precision
     */
    default Sender geoHashColumn(CharSequence name, long bits, int precisionBits) {
        throw new LineSenderException("current protocol version does not support geohash");
    }

    /**
     * Add a GEOHASH column value from a base32 geohash string (e.g. "u33d8").
     * <p>
     * The string is decoded as standard geohash base32 (lower- or upper-case;
     * characters in {@code 0-9} and {@code b c d e f g h j k m n p q r s t u v w x
     * y z}; {@code a, i, l, o} are not part of the alphabet). Each character
     * contributes 5 bits, so a 4-character string produces a 20-bit geohash and
     * the longest accepted input is 12 characters (60 bits).
     * <p>
     * The first call locks the column at {@code value.length() * 5} bits; all
     * subsequent rows must supply strings of the same length.
     * In schema-aware mode, the server column must be a GEOHASH with exactly that
     * precision, STRING, or VARCHAR. Text targets receive the corresponding binary
     * bit string. Legacy mode keeps the native GEOHASH wire representation and
     * server-side conversion behavior.
     *
     * @param name  name of the column
     * @param value base32 geohash string, 1..12 characters; must not be null or empty
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support
     *                             GEOHASH, the string is null, empty, longer than 12
     *                             characters, contains non-base32 characters, or its
     *                             derived precision does not match the column's
     *                             previously locked precision
     */
    default Sender geoHashColumn(CharSequence name, CharSequence value) {
        throw new LineSenderException("current protocol version does not support geohash");
    }

    /**
     * Highest frame sequence number (FSN) the server has acknowledged.
     * Returns {@code -1} while nothing has ever been published in this
     * sender's lifetime, and always on transports that do not track FSNs
     * (HTTP, TCP, UDP). On a live sender the value never collapses back to
     * {@code -1}: after a symbol-dictionary recycle the accessor keeps
     * reporting the last pre-swap durable watermark until the fresh epoch
     * publishes. (After {@code close()} the reading is unspecified.)
     * Like every FSN this sender reports, the value is scoped to this sender
     * instance; see {@link #flushAndGetSequence()}.
     * <br>
     * Snapshot accessor: for a bounded blocking wait, use
     * {@link #awaitAckedFsn(long, long)}.
     *
     * @return highest acknowledged FSN, or {@code -1} if none or unsupported
     */
    default long getAckedFsn() {
        return -1L;
    }

    /**
     * A snapshot of this sender's connection health: whether it is connected, since when it has been without a
     * connection, how many connect rounds have failed since, and the most recent failure with its class
     * (design/qwp-token-provider-spec.md, section 8.4). A store-and-forward sender retries an outage - a revoked
     * credential, an unreachable cluster - indefinitely while the application keeps writing; this is how to see
     * that it has not reached the server. Cheap and safe to call from any thread: it never waits on I/O or on the
     * sender's I/O thread, so it can back a health endpoint. It never contains a credential.
     *
     * @return the current health
     * @throws UnsupportedOperationException for transports that do not track connection health: only the
     *                                       WebSocket (QWP) sender does
     */
    default ConnectionHealth health() {
        throw new UnsupportedOperationException("connection health is only available for WebSocket (QWP) senders");
    }

    /**
     * Add a column with a 32-bit signed integer value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support INT
     */
    default Sender intColumn(CharSequence name, int value) {
        throw new LineSenderException("current protocol version does not support int");
    }

    /**
     * Add an IPv4 column value, as a packed 32-bit address in host byte order
     * (e.g. 192.168.1.1 -> 0xC0A80101).
     * <p>
     * Per QuestDB convention, the bit pattern 0 (i.e. 0.0.0.0) is the IPv4
     * NULL sentinel and surfaces as NULL on read.
     *
     * @param name    name of the column
     * @param address packed IPv4 address
     * @return this instance for method chaining
     */
    default Sender ipv4Column(CharSequence name, int address) {
        throw new LineSenderException("current protocol version does not support ipv4");
    }

    /**
     * Add an IPv4 column value from a dotted-quad string (e.g. "192.168.1.1").
     *
     * A null reference skips the column for the current row. The literal
     * {@code "null"} (case-insensitive) and the exact address
     * {@code "0.0.0.0"} are rejected; omit the setter or pass a null reference
     * to write a missing value.
     * Legacy dotted aliases such as {@code ".0.0.0.0."} are accepted and
     * normalized to the IPv4 NULL value.
     *
     * @param name    name of the column
     * @param address dotted-quad IPv4 address, or null to skip the column
     * @return this instance for method chaining
     * @throws LineSenderException if the address fails to parse, represents a
     *                             rejected NULL sentinel, or the
     *                             configured protocol version does not support IPv4
     */
    default Sender ipv4Column(CharSequence name, CharSequence address) {
        throw new LineSenderException("current protocol version does not support ipv4");
    }

    /**
     * Add a LONG256 column value, packed as four 64-bit words, least-significant first
     * (so the 256-bit value is {@code (l3 << 192) | (l2 << 128) | (l1 << 64) | l0}).
     * In schema-aware mode, setting all four words to {@link Long#MIN_VALUE}
     * writes SQL NULL. Any other combination, including a partial match, is a value.
     * Legacy mode preserves its existing behavior: the four words are emitted as
     * native LONG256 wire data and server-side null/conversion handling applies.
     *
     * @param name name of the column
     * @param l0   bits 0..63 (least significant)
     * @param l1   bits 64..127
     * @param l2   bits 128..191
     * @param l3   bits 192..255 (most significant)
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support LONG256
     */
    default Sender long256Column(CharSequence name, long l0, long l1, long l2, long l3) {
        throw new LineSenderException("current protocol version does not support long256");
    }

    /**
     * Add a column with an integer value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    Sender longColumn(CharSequence name, long value);


    /**
     * Advisory request to start a fresh symbol-dictionary epoch. The reset
     * runs at the next {@code table(...)} call that finds all published data
     * acknowledged, no row in progress and the I/O loop holding a live
     * connection. A request outstanding longer than
     * {@link LineSenderBuilder#symbolDictResetMaxWaitMillis(long)} pauses one
     * {@code table(...)} call for up to that long to drain the backlog; a
     * call made while the loop is reconnecting skips that pause and leaves
     * the request pending. If the backlog still does not drain, the request
     * stays pending and may be deferred indefinitely under sustained
     * saturation or a long outage. {@code table(...)}
     * is the only trigger point: a caller that never starts another row
     * never starts a recycle. A recycle that a {@code table(...)} call has
     * already started but could not finish (a transient failure mid-swap) is
     * resumed on the producer thread. While the swap's rebuild is pending,
     * the next {@code table(...)}, {@code flush()} or {@code drain(...)}
     * call completes it, and an {@code at(...)} or {@code atNow()} fails
     * and rolls back its row. While only the outgoing loop's close is
     * pending, any of those calls finishes it and the armed recycle re-fires
     * at a later {@code table(...)} call. No-op on transports without a
     * symbol dictionary.
     * <p>
     * The request bypasses the anti-thrash re-arm floor for that one swap and
     * does not lower it: the floor only ever rises, so a scheduled manual
     * reset cannot re-open the automatic recycle's doubling ladder.
     * <p>
     * Also a permanent no-op on a sender configured with
     * {@code symbol_dict_reset=off} ({@link LineSenderBuilder#symbolDictReset(boolean)}):
     * that knob gates the arming path this request feeds, so the request is
     * accepted and never acted on.
     * <p>
     * Call on the producing thread only: like every other {@code Sender}
     * method, this mutates producer-side state and is not thread-safe.
     */
    default void resetSymbolDictionary() {
    }

    /**
     * Clear the internal buffers, discarding any unsent data.
     * <br>
     * This method discards all buffered data that hasn't been sent to the server yet,
     * allowing you to start fresh with new data. The auto-flush timer is reset and will
     * restart based on the configured auto-flush interval when the next row is added.
     * <br>
     * This is useful for error recovery when you encounter a permanent error (e.g., invalid
     * data format) and want to continue sending new data without retrying the problematic data.
     * After calling this method, you can start building a new row by calling {@link #table(CharSequence)}.
     * <br>
     * Note: This method is only available for HTTP transport. TCP transport doesn't support
     * this operation.
     *
     * @see #flush()
     */
    void reset();

    /**
     * Add a column with a 16-bit signed integer value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support SHORT
     */
    default Sender shortColumn(CharSequence name, short value) {
        throw new LineSenderException("current protocol version does not support short");
    }

    /**
     * Add a column with a string value.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    Sender stringColumn(CharSequence name, CharSequence value);

    /**
     * Add a column with a symbol value. You must call add symbols before adding any other column types.
     *
     * @param name  name of the column
     * @param value value to add
     * @return this instance for method chaining
     */
    Sender symbol(CharSequence name, CharSequence value);

    /**
     * Select the table for a new row. This is always the first method to start an error. It's an error to call other
     * methods without calling this method first.
     * <br>
     * After calling this method you can start adding columns to the row and then call {@link #atNow()} or {@link #at(Instant)}
     * to finalize the row. You can then start a new row by calling this method again.
     * <br>
     * If you want to cancel the current row, you can call {@link #cancelRow()}.
     * QWP WebSocket senders resolve the table's schema here when the server speaks schema-aware QWP, so the call can
     * wait up to {@code schema_wait_millis}; under {@link SchemaMode#STRICT} with an asynchronous initial connect, the
     * wait includes the first connection. Schema errors can therefore surface here, before the row has any values. A
     * failure leaves the table selected and no row started, and calling this method again retries the resolution.
     * {@link SchemaMode} decides what happens when the schema is not obtainable. When the table has no pending rows,
     * for example after a flush, the first setter of the next row resolves the schema again.
     *
     * @param table name of the table
     * @return this instance for method chaining
     */
    Sender table(CharSequence table);

    /**
     * Add a column with a timestamp value.
     * <p>
     * A column named like the table's designated timestamp sets the row's designated
     * timestamp, and its value takes precedence over the timestamp passed to {@code at()}.
     * The exception is a QWP WebSocket sender that encodes the row without the table's
     * schema, such as under {@link SchemaMode#OFF}: it sends the column and the
     * {@code at()} timestamp, and the server rejects the batch. {@code at()} sets the
     * designated timestamp on every transport.
     *
     * @param name  name of the column
     * @param value timestamp value since epoch
     * @param unit  timestamp value unit
     * @return this instance for method chaining
     */
    Sender timestampColumn(CharSequence name, long value, ChronoUnit unit);

    /**
     * Add a column with a timestamp value. A column named like the table's designated
     * timestamp sets the row's designated timestamp, as
     * {@link #timestampColumn(CharSequence, long, ChronoUnit)} describes.
     *
     * @param name  name of the column
     * @param value timestamp value
     * @return this instance for method chaining
     */
    Sender timestampColumn(CharSequence name, Instant value);

    /**
     * Add a UUID column value, packed as two 64-bit halves.
     *
     * @param name name of the column
     * @param lo   low 64 bits of the UUID
     * @param hi   high 64 bits of the UUID
     * @return this instance for method chaining
     * @throws LineSenderException if the configured protocol version does not support UUID
     */
    default Sender uuidColumn(CharSequence name, long lo, long hi) {
        throw new LineSenderException("current protocol version does not support uuid");
    }

    /**
     * Initial-connect behavior for the WebSocket cursor SF transport.
     * <ul>
     *   <li>{@link #OFF} — single attempt on the user thread; a startup
     *       failure throws immediately. Correct for fail-fast deployments
     *       where a misconfigured host should not stall app startup.</li>
     *   <li>{@link #SYNC} — same retry loop the in-flight reconnect path
     *       uses, but it runs on the user thread inside {@code fromConfig}.
     *       Blocks up to {@code reconnect_max_duration_millis}. Auth/upgrade
     *       failures stay terminal. Useful when the server is expected to
     *       come up shortly after the producer and the producer is willing
     *       to wait.</li>
     *   <li>{@link #ASYNC} — {@code fromConfig} returns immediately with an
     *       unconnected sender; the I/O thread runs the same retry loop in
     *       the background. The user thread can call {@code at()} /
     *       {@code flush()} immediately; rows accumulate in the cursor SF
     *       engine until the wire is up. {@link SchemaMode} decides whether a
     *       row written before the first upgrade waits for schema negotiation
     *       or uses the legacy conversion contract. Transport failures
     *       (unreachable or
     *       dropped server) retry indefinitely and are never surfaced -- the
     *       buffered rows are safe in SF and the server may still appear. A
     *       terminal auth, upgrade or capability rejection on the initial
     *       connect (before the wire has ever come up) has no caller left to
     *       throw at, so it is delivered to the async error inbox as a
     *       {@link io.questdb.client.SenderError}; wire {@code error_handler=...}
     *       to observe it. Once the wire has come up even once, SF owns the
     *       buffered data and the same rejections (e.g. a credential rotation)
     *       become transients retried indefinitely.</li>
     * </ul>
     * <p>
     * Default resolution when the caller does not pick a value:
     * {@link #SYNC} if any {@code reconnect_*} knob was tuned explicitly
     * (so the budget the user wrote actually applies to the first connect),
     * otherwise {@link #OFF}. Pass an explicit value to override -- an
     * explicit {@link #OFF} alongside a tuned {@code reconnect_*} budget
     * still gets {@link #OFF}.
     */
    enum InitialConnectMode {
        OFF,
        SYNC,
        ASYNC
    }

    /**
     * Row-encoding contract of the WebSocket (QWP) sender when the server speaks
     * schema-aware QWP. It decides what a row does when its table's schema is
     * not obtainable at the moment the row starts: before the first upgrade
     * completes under {@link InitialConnectMode#ASYNC}, while the wire is down
     * during an outage, or while a schema lookup is still pending. It is
     * independent of {@link InitialConnectMode}, which only governs how
     * {@code fromConfig} behaves before the first successful upgrade.
     * <ul>
     *   <li>{@link #AUTO} (default) — a row uses the strict schema contract
     *       whenever a schema is obtainable: from the batch's pinned snapshot,
     *       from the cache, or from a lookup that completes within
     *       {@code schema_wait_millis} while the wire is up and not backed up
     *       behind a store-and-forward backlog. Otherwise the row
     *       uses the legacy conversion contract; schema unavailability never
     *       fails a row. AUTO skips network schema waits while disconnected or
     *       draining a backlog, defers repeated failed cold lookups on the same
     *       connection for one second (cleared immediately on reconnect), and
     *       logs a warning once per table when falling back to legacy encoding. The server, not
     *       the client, validates legacy rows, and values such as nanosecond
     *       timestamps use their legacy representation.</li>
     *   <li>{@link #STRICT} — requires schema-aware QWP and never encodes a row
     *       with the legacy contract. During the WebSocket upgrade, the sender
     *       rejects any endpoint that does not confirm schema support: initial
     *       connect fails fast (or skips old endpoints to connect to an
     *       upgraded one), and mid-session reconnects retry without killing
     *       the sender. Background orphan drainers skip schema negotiation
     *       because persisted QWP frames carry their own encoding. A row whose
     *       schema is not obtainable waits up to {@code schema_wait_millis},
     *       across reconnects, and then fails with
     *       {@link LineSenderSchemaException} ({@code SCHEMA_UNAVAILABLE}).
     *       Under {@link InitialConnectMode#ASYNC} the first row also waits for
     *       the first upgrade.</li>
     *   <li>{@link #OFF} — every row uses the legacy conversion contract, and
     *       the sender neither requests schema support nor looks up schemas.</li>
     * </ul>
     * <p>
     * A table keeps one contract while it holds pending rows: later rows of the
     * table use the contract of its first pending row, and the first row after
     * a flush consults the schema again. Tables with different contracts can
     * share a batch.
     * <p>
     * The sender converts values to the column types of a cached schema. The
     * server reports a schema change, such as
     * {@code ALTER TABLE ... ALTER COLUMN ... TYPE}, in its reply to a batch
     * that writes the table; a reply without one confirms the cached schema.
     * While the connection is up, a batch looks up again a schema the server has
     * not confirmed for {@code schema_ttl_millis} (default 1 s), which costs it
     * one round trip. Rows converted before the sender learns of a change keep
     * the old wire type: rows sent before the reply arrives, rows written within
     * that TTL, and rows written while the connection is down. The server accepts
     * those rows only
     * when it supports converting the old wire type to the altered column type
     * (for example, FLOAT into a column widened to DOUBLE) and rejects the batch
     * otherwise.
     * <p>
     * The sender treats that rejection
     * ({@link SenderError.Category#SCHEMA_MISMATCH}) as
     * {@link SenderError.Policy#TERMINAL}, stops draining, and throws
     * {@link LineSenderServerException} on the next producer call. In
     * memory-backed mode (no {@code sf_dir}), rebuilding the sender discards
     * all unacknowledged buffered frames. With {@code sf_dir}, a restarted
     * sender keeps replaying the rejected frame and halting until you recover
     * the slot (see {@link LineSenderBuilder#storeAndForwardDir(String)}).
     * Stop producing and drain (or close) senders before running an
     * {@code ALTER COLUMN TYPE} that the server does not convert from the old
     * wire type.
     * <p>
     * A change can also show as a row the cached schema rejects, such as a
     * fractional value for a column just widened from INT to DOUBLE. On a
     * known-column rejection, the sender rolls back the row and checks the
     * cache (for already-arrived ACK feedback) or queries the server (waiting
     * up to {@code schema_wait_millis} while the connection stays up, at most
     * once per second per table, backing off for at least the failed wait after
     * a timeout).
     * If the offending column changed or disappeared (or the table became
     * missing or too large), the sender throws
     * {@link LineSenderSchemaException} with
     * {@link LineSenderSchemaException.Reason#SCHEMA_CHANGED}; retrying the row
     * flushes any old-typed pending rows before binding to the new schema (the
     * server rejects that flushed batch if the old wire type is no longer
     * accepted by the altered column) and converts the retried row to the new
     * schema. While disconnected or rate-limited, the rejection keeps its
     * original reason and schedules a re-check for the next row once able.
     * <p>
     * The sender parses text written to a DATE or timestamp column itself. It
     * takes a time zone as {@code Z}, {@code UTC}, {@code GMT} or a numeric offset
     * such as {@code +01:00}, and rejects the row for a zone name such as
     * {@code EST} or {@code Europe/Berlin}: a name resolves through the zone data
     * of the JVM that parses it, which can differ between client and server.
     */
    enum SchemaMode {
        AUTO,
        STRICT,
        OFF
    }

    /**
     * Durability contract for the store-and-forward write path. Selects when
     * the SF segment file is fsynced; trades latency / throughput for
     * crash-survival of unacked frames.
     * <ul>
     *   <li>{@link #MEMORY} — never fsync explicitly. Bytes live in the OS
     *       page cache; survive a JVM crash but not an OS crash. Default
     *       and the lowest-latency setting.</li>
     *   <li>{@link #PERIODIC} — checkpoint published frames in the background
     *       at {@code sf_sync_interval_millis}. The configured interval is a
     *       target cadence; scheduler and storage latency add to the actual
     *       power-loss recovery window.</li>
     *   <li>{@link #FLUSH} — reserved for a future synchronous
     *       {@code Sender.flush()} barrier; currently rejected by
     *       {@code build()}.</li>
     *   <li>{@link #APPEND} — reserved for a future barrier after every frame
     *       append; currently rejected by {@code build()}.</li>
     * </ul>
     */
    enum SfDurability {
        MEMORY,
        FLUSH,
        APPEND,
        PERIODIC
    }

    /**
     * Configure TLS mode.
     * Most users should not need to use anything but the default mode.
     */
    enum TlsValidationMode {

        /**
         * Sender validates a server certificate chain and throws an exception
         * when a certificate is not trusted.
         */
        DEFAULT,

        /**
         * Suitable for testing. In this mode Sender does not validate a server certificate chain.
         * This is inherently insecure and should never be used in a production environment.
         * Useful in test environments with self-signed certificates.
         */
        INSECURE
    }

    /**
     * Transport to use for communication with a QuestDB server.
     */
    enum Transport {
        /**
         * Use HTTP transport to communicate with a QuestDB server.
         * <p>
         * This transport is suitable for most use-cases. It provides stronger transactional guarantees and better
         * feedback in case of errors.
         */
        HTTP,

        /**
         * Use TCP transport to communicate with a QuestDB server.
         * <p>
         * Most users should not need to use this transport. It's left for compatibility with older versions of QuestDB
         * and for use-cases where HTTP transport is not suitable, when communicating with a QuestDB server over a high-latency
         * network
         */
        TCP,

        /**
         * Fire-and-forget binary ingestion over UDP.
         * <p>
         * UDP transport sends datagrams without waiting for acknowledgement. It is suitable for
         * high-throughput scenarios where occasional message loss is acceptable.
         */
        UDP,

        /**
         * Use WebSocket transport to communicate with a QuestDB server.
         * <p>
         * WebSocket transport uses the QWP v1 binary protocol for efficient data ingestion.
         * It supports both synchronous and asynchronous modes with flow control.
         */
        WEBSOCKET
    }

    /**
     * Builder class to construct a new instance of a Sender.
     * <br>
     * Example usage for HTTP transport:
     * <pre>{@code
     * try (Sender sender = Sender.builder(Sender.Transport.HTTP)
     *  .address("localhost:9000")
     *  .build()) {
     *      sender.table(tableName).column("value", 42).atNow();
     *      sender.flush();
     *  }
     * }</pre>
     * <br>
     * Example usage for HTTP transport and TLS:
     * <pre>{@code
     * try (Sender sender = Sender.builder(Sender.Transport.HTTP)
     *  .address("localhost:9000")
     *  .enableTls()
     *  .build()) {
     *    sender.table(tableName).column("value", 42).atNow();
     *    sender.flush();
     *   }
     * }</pre>
     * <br>
     * Example usage for TCP transport and TLS:
     * <pre>{@code
     * try (Sender sender = Sender.builder(Sender.Transport.TCP)
     *  .address("localhost:9000")
     *  .enableTls()
     *  .build()) {
     *    sender.table(tableName).column("value", 42).atNow();
     *    sender.flush();
     *   }
     * }</pre>
     *
     * @see Sender#fromConfig(CharSequence) for creating a Sender directly from a configuration String
     */
    final class LineSenderBuilder {
        private static final int AUTO_FLUSH_DISABLED = 0;
        // Warn once per process when an application-supplied token provider is used over ws:: (spec section 9).
        private static final AtomicBoolean CLEARTEXT_PROVIDER_WARNED = new AtomicBoolean();
        private static final String TLS_ROOTS_INSECURE_CONFIG_ERROR = "tls_roots cannot be combined with tls_verify=unsafe_off; remove tls_verify to use custom roots, or remove tls_roots to disable certificate validation";
        // close() drain timeout. Default applied at build() time. 0 or -1
        // means "fast close" (skip the drain entirely); any positive value
        // bounds the wait for ackedFsn to catch up to publishedFsn. Uses
        // its own sentinel because -1 is a documented user-facing value
        // and would otherwise collide with PARAMETER_NOT_SET_EXPLICITLY.
        private static final long CLOSE_FLUSH_TIMEOUT_NOT_SET = Long.MIN_VALUE;
        private static final int DEFAULT_AUTO_FLUSH_INTERVAL_MILLIS = 1_000;
        private static final int DEFAULT_AUTO_FLUSH_ROWS = 75_000;
        private static final int DEFAULT_BUFFER_CAPACITY = 64 * 1024;
        // Default close() drain timeout: block up to 60s waiting for the
        // server to ACK everything published into the engine before
        // shutting down the I/O loop. The wide default reflects what real
        // workloads need on the close path -- catch-up replicas, slow
        // consumers, and small server send buffers under chunky payloads
        // all routinely take tens of seconds to acknowledge a backlog,
        // and silently dropping unacked rows in close() is a much worse
        // default than spending the wall-clock to wait. Callers who want
        // a tighter close budget either set close_flush_timeout_millis
        // explicitly or call the new drain(timeoutMillis) before close().
        private static final long DEFAULT_CLOSE_FLUSH_TIMEOUT_MILLIS = 60_000L;
        private static final int DEFAULT_HTTP_PORT = 9000;
        private static final int DEFAULT_HTTP_TIMEOUT = 30_000;
        private static final int DEFAULT_MAXIMUM_BUFFER_CAPACITY = 100 * 1024 * 1024;
        private static final int DEFAULT_MAX_BACKGROUND_DRAINERS = 4;
        private static final int DEFAULT_MAX_BACKOFF_MILLIS = 1_000;
        // Default ceiling on cursor-allocated bytes (active + sealed segments).
        // RAM is precious; if you're not persisting to disk, you don't get
        // to balloon. Memory mode = 128 MiB (32 segments at default size).
        private static final long DEFAULT_MAX_BYTES_MEMORY = 128L * 1024 * 1024;
        // Disk is cheap and SF's job is to absorb backpressure during wire
        // outages — the cap should be large enough that normal traffic
        // never approaches it. SF mode = 10 GiB (2560 segments at default
        // size). Users can lower this on space-constrained hosts.
        private static final long DEFAULT_MAX_BYTES_SF = 10L * 1024 * 1024 * 1024;
        private static final int DEFAULT_MAX_DATAGRAM_SIZE = 1400;
        private static final int DEFAULT_MAX_NAME_LEN = 127;
        private static final long DEFAULT_MAX_RETRY_NANOS = TimeUnit.SECONDS.toNanos(10); // keep sync with the contract of the configuration method
        private static final long DEFAULT_MIN_REQUEST_THROUGHPUT = 100 * 1024; // 100KB/s, keep in sync with the contract of the configuration method
        // Default per-segment size for the cursor SF/memory-mode ring (4 MiB).
        // Smaller than the legacy 64 MiB default — cursor has no per-rotation
        // syscall cost so smaller segments give finer trim granularity and
        // make the cap arithmetic friendlier (cap / segment >> 2).
        private static final long DEFAULT_SEGMENT_BYTES = 4L * 1024 * 1024;
        private static final long DEFAULT_SF_SYNC_INTERVAL_MILLIS = 5_000L;
        // Slot identity within sfDir. Each sender owns <sfDir>/<senderId>/ and
        // takes an advisory exclusive lock there. Default "default" is fine for
        // single-sender deployments; multi-sender setups must set this explicitly
        // or the second sender will fail with "sf slot already in use".
        private static final String DEFAULT_SENDER_ID = "default";
        private static final int DEFAULT_TCP_PORT = 9009;
        private static final int DEFAULT_UDP_PORT = 9007;
        private static final int DEFAULT_WEBSOCKET_PORT = 9000;
        private static final int DEFAULT_WS_AUTO_FLUSH_BYTES = 0;
        private static final long DEFAULT_WS_AUTO_FLUSH_INTERVAL_NANOS = 100_000_000L; // 100ms
        private static final int DEFAULT_WS_AUTO_FLUSH_ROWS = 1_000;
        // Cadence at which the SF cursor I/O loop sends a keepalive PING
        // while waiting on STATUS_DURABLE_ACK frames. Default applied at
        // build() time. 0 or negative is a documented "disable" value, so
        // a Long.MIN_VALUE sentinel keeps it distinguishable from "unset".
        private static final long DURABLE_ACK_KEEPALIVE_NOT_SET = Long.MIN_VALUE;
        private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(LineSenderBuilder.class);
        // How many quarantined copies of one slot may pile up under sf_dir before build()
        // refuses to set aside another. Each is an unreplayable slot a human still has to
        // look at; accumulating them without bound would turn a disk-space problem into a
        // second incident.
        private static final int MAX_QUARANTINE_SLOT_ATTEMPTS = 64;
        private static final int MIN_BUFFER_SIZE = AuthUtils.CHALLENGE_LEN + 1; // challenge size + 1;
        // sf-client.md section 4.4: the inbox capacity must accommodate the
        // distinct error categories in a bursty error stream so that drop-oldest
        // does not erase the trailing distribution of categories.
        private static final int MIN_ERROR_INBOX_CAPACITY = 16;
        // The PARAMETER_NOT_SET_EXPLICITLY constant is used to detect if a parameter was set explicitly in configuration parameters
        // where it matters. This is needed to detect invalid combinations of parameters. Why?
        // We want to fail-fast even when an explicitly configured options happens to be same value as the default value,
        // because this still indicates a user error and silently ignoring it could lead to hard-to-debug issues.
        private static final int PARAMETER_NOT_SET_EXPLICITLY = -1;
        private static final int PORT_NOT_SET = -1;
        private static final int PROTOCOL_HTTP = 1;
        private static final int PROTOCOL_TCP = 0;
        private static final int PROTOCOL_UDP = 3;
        private static final int PROTOCOL_WEBSOCKET = 2;
        @TestOnly
        private static volatile Runnable quarantineAfterCloseHook;
        @TestOnly
        private static volatile FilesFacade quarantineFilesFacade = FilesFacade.INSTANCE;
        // Suffix for a slot set aside by quarantineTornSlot. Deliberately NOT the
        // sender's own slot name, so a restarted sender does not re-adopt it as its own;
        // quarantineTornSlot then marks it .failed, so the orphan drainer skips it too and
        // the bytes stay put for a human to inspect and resend.
        private static final String QUARANTINE_SLOT_SUFFIX =
                OrphanScanner.QUARANTINE_SLOT_INFIX;
        private final ObjList<String> hosts = new ObjList<>();
        private final IntList ports = new IntList();
        private long authTimeoutMillis = QwpWebSocketSender.DEFAULT_AUTH_TIMEOUT_MS;
        private int autoFlushBytes = PARAMETER_NOT_SET_EXPLICITLY;
        // Set by disableAutoFlush(). auto_flush_interval=off also stores the interval as
        // Integer.MAX_VALUE, so the WebSocket validation keys on this flag to reject only the
        // full disable and accept the interval-only opt-out.
        private boolean autoFlushDisabled;
        private int autoFlushIntervalMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private int autoFlushRows = PARAMETER_NOT_SET_EXPLICITLY;
        private int bufferCapacity = PARAMETER_NOT_SET_EXPLICITLY;
        private long closeFlushTimeoutMillis = CLOSE_FLUSH_TIMEOUT_NOT_SET;
        // Upper bound (ms) on the TCP connect. PARAMETER_NOT_SET_EXPLICITLY ->
        // 0: the OS connect timeout applies, except with managed discovery and
        // in background drainers, see QwpWebSocketSender.effectiveConnectTimeoutMs.
        private int connectTimeoutMillis = PARAMETER_NOT_SET_EXPLICITLY;
        // Optional user-supplied async connection-event listener. When null,
        // the sender uses DefaultSenderConnectionListener.INSTANCE
        // (loud-not-silent log of every transition).
        private io.questdb.client.SenderConnectionListener connectionListener;
        // Bounded inbox capacity for the async connection-event dispatcher.
        // PARAMETER_NOT_SET_EXPLICITLY → spec default (64).
        private int connectionListenerInboxCapacity = PARAMETER_NOT_SET_EXPLICITLY;
        // Optional user-supplied observer for background orphan-slot drainer
        // events (durable-ack capability-gap retries, all-replica failover
        // windows, persistent-failure escalation). When null, drainers run
        // without a listener. Only meaningful with drainOrphans=true.
        private io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerListener drainerListener;
        // Orphan adoption: when true, the foreground sender scans
        // <sf_dir>/*/ at startup for sibling slots that hold unacked data
        // and reports them. Default false. Spec calls for spawning
        // background drainers to actually empty those slots; the drainer
        // runtime lands in a follow-up commit. For now we surface the
        // count via logging so users can confirm orphans are being seen.
        private boolean drainOrphans = false;
        // Orphan-scan exclusion for the connection pool. The pool co-manages
        // exactly <orphanDrainBase>-<i> for i in [0, orphanDrainSlotCount) and
        // recovers each of those on (re)creation, so pooled senders must never
        // treat one another's live slots as drainable orphans. Anything else --
        // a different base, a bare un-suffixed id, OR a same-base index at or
        // above the count (a slot left behind by a larger pool before maxSize
        // shrank) -- is still drained, so unacked data is never stranded.
        private String orphanDrainBase;
        private int orphanDrainSlotCount;
        private long durableAckKeepaliveIntervalMillis = DURABLE_ACK_KEEPALIVE_NOT_SET;
        private boolean durableAckTiersExplicitlySet;
        private long keepaliveIntervalMillis = CursorWebSocketSendLoop.DEFAULT_KEEPALIVE_INTERVAL_MILLIS;
        private ManagedDiscoveryClient managedDiscoveryClient;
        private DiscoveryConnectConfig managedDiscoveryConnectConfig;
        private String managedStorageNamespace;
        private String managedDatabaseId;
        private long managedLookupTimeoutMillis = 5_000L;
        // Optional user-supplied async error handler. When null, the sender
        // uses DefaultSenderErrorHandler.INSTANCE (loud-not-silent log).
        private io.questdb.client.SenderErrorHandler errorHandler;
        // Bounded inbox capacity for the async error dispatcher.
        // PARAMETER_NOT_SET_EXPLICITLY → spec default (256).
        private int errorInboxCapacity = PARAMETER_NOT_SET_EXPLICITLY;
        private int maxFrameRejections = PARAMETER_NOT_SET_EXPLICITLY;
        private long poisonMinEscalationWindowMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private long catchUpCapGapMinEscalationWindowMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private boolean symbolDictReset = QwpWebSocketSender.DEFAULT_SYMBOL_DICT_RESET_ENABLED;
        private int symbolDictResetThreshold = PARAMETER_NOT_SET_EXPLICITLY;
        private long symbolDictResetMaxWaitMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private String httpPath;
        private String httpSettingsPath;
        private int httpTimeout = PARAMETER_NOT_SET_EXPLICITLY;
        private String httpToken;
        private HttpTokenProvider httpTokenProvider;
        // A token_provider selected by the connect string (wss:: only). Resolved through the process-wide
        // TokenProviderRegistry when build() connects - never at parse time, so validating a configuration
        // fetches no token - and released when the sender closes.
        private TokenProviderSpec tokenProviderSpec;
        // Drives the initial-connect strategy. null means "not set
        // explicitly", which build() resolves to SYNC when any reconnect_*
        // knob was tuned by the user, otherwise OFF. SYNC retries on the
        // user thread up to the reconnect cap. ASYNC returns immediately
        // and lets the I/O thread retry every endpoint/transport failure in
        // the background without surfacing it to the producer.
        private InitialConnectMode initialConnectMode = null;
        private String keyId;
        private int maxBackgroundDrainers = DEFAULT_MAX_BACKGROUND_DRAINERS;
        private int maxBackoffMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private int maxDatagramSize = PARAMETER_NOT_SET_EXPLICITLY;
        private int maxNameLength = PARAMETER_NOT_SET_EXPLICITLY;
        private int maximumBufferCapacity = PARAMETER_NOT_SET_EXPLICITLY;
        private final HttpClientConfiguration httpClientConfiguration = new DefaultHttpClientConfiguration() {
            @Override
            public int getInitialRequestBufferSize() {
                return bufferCapacity == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_BUFFER_CAPACITY : bufferCapacity;
            }

            @Override
            public int getMaximumRequestBufferSize() {
                return maximumBufferCapacity == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_MAXIMUM_BUFFER_CAPACITY : maximumBufferCapacity;
            }

            @Override
            public String getSettingsPath() {
                return httpSettingsPath == null ? super.getSettingsPath() : httpSettingsPath;
            }

            @Override
            public int getTimeout() {
                return httpTimeout == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_HTTP_TIMEOUT : httpTimeout;
            }

            @Override
            public int getConnectTimeout() {
                return connectTimeoutMillis == PARAMETER_NOT_SET_EXPLICITLY ? 0 : connectTimeoutMillis;
            }
        };
        private long minRequestThroughput = PARAMETER_NOT_SET_EXPLICITLY;
        private int multicastTtl = PARAMETER_NOT_SET_EXPLICITLY;
        // Owner of the tables and columns the sender auto-creates (WebSocket only), or null.
        private String ownedBy;
        private String password;
        private PrivateKey privateKey;
        private int protocol = PARAMETER_NOT_SET_EXPLICITLY;
        private int protocolVersion = PARAMETER_NOT_SET_EXPLICITLY;
        private long reconnectInitialBackoffMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private long reconnectMaxBackoffMillis = PARAMETER_NOT_SET_EXPLICITLY;
        // Reconnect policy. Defaults applied at build() time. Per-outage
        // time cap (default 300_000), initial backoff (default 100), and
        // max backoff (default 5_000) for the cursor I/O loop's exponential
        // retry-with-jitter loop.
        private long reconnectMaxDurationMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private int durableAckTiers = DurableAckTiers.NONE;
        private int retryTimeoutMillis = PARAMETER_NOT_SET_EXPLICITLY;
        // Row-encoding contract when a schema is not obtainable (WebSocket
        // only). null means "not set explicitly", which build() resolves to
        // AUTO.
        private SchemaMode schemaMode = null;
        // How long a server-confirmed cached table schema stays fresh before
        // the next batch re-validates with DESCRIBE while the wire is up.
        private long schemaTtlMillis = PARAMETER_NOT_SET_EXPLICITLY;
        // Upper bound for one schema wait: the initial handshake, if still
        // pending, plus one DESCRIBE round trip. Reconnects consume the same
        // budget.
        private long schemaWaitMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private boolean transactional;
        private String senderId = DEFAULT_SENDER_ID;
        // Per-append deadline for SF appendBlocking spin-then-throw. Used to
        // be a hardcoded 30s constant; expose so tight-SLA users can lower
        // and offline-tolerant users can raise.
        private long sfAppendDeadlineMillis = PARAMETER_NOT_SET_EXPLICITLY;
        // Store-and-forward (WebSocket only). SF is enabled iff sfDir is non-null —
        // there is no separate on/off flag (presence of the directory is the switch).
        // null sfDir → memory-only async ingest (same lock-free architecture, no disk).
        private String sfDir;
        // Durability contract for SF append/flush. FLUSH and APPEND remain
        // deferred follow-ups; PERIODIC uses the segment manager.
        private SfDurability sfDurability = SfDurability.MEMORY;
        private long sfMaxSegmentBytes = PARAMETER_NOT_SET_EXPLICITLY;
        private long sfMaxTotalBytes = PARAMETER_NOT_SET_EXPLICITLY;
        // Budget shared with other senders (a sender pool's), or null for a
        // private budget of sfMaxTotalBytes. See storeAndForwardSharedBudget.
        private SegmentBudget sfSharedBudget;
        private long sfSyncIntervalMillis = PARAMETER_NOT_SET_EXPLICITLY;
        private boolean shouldDestroyPrivKey;
        private boolean tlsEnabled;
        private boolean tlsEnabledExplicitly;
        private TlsValidationMode tlsValidationMode;
        private char[] trustStorePassword;
        private String trustStorePath;
        private String username;

        private LineSenderBuilder() {

        }

        private LineSenderBuilder(int protocol) {
            this.protocol = protocol;
        }

        /**
         * Set address of a QuestDB server. It can be either a domain name or a textual representation of an IP address.
         * Only IPv4 addresses are supported.
         * <br>
         * Optionally, you can also include a port. In this can you separate a port from the address by using a colon.
         * Example: my.example.org:54321.
         * <p>
         * If you include a port then you must not call {@link LineSenderBuilder#port(int)}.
         *
         * @param address address of a QuestDB server
         * @return this instance for method chaining.
         */
        public LineSenderBuilder address(CharSequence address) {
            if (Chars.isBlank(address)) {
                throw new LineSenderException("address cannot be empty nor null");
            }
            int portIndex = Chars.indexOf(address, ':');
            if (portIndex + 1 == address.length()) {
                throw new LineSenderException("invalid address, use IPv4 address or a domain name [address=").put(address).put("]");
            }
            String hostSansPort;
            int parsedPort = -1;
            if (portIndex != -1) {
                try {
                    parsedPort = Numbers.parseInt(address, portIndex + 1, address.length());
                    if (parsedPort < 1 || parsedPort > 65535) {
                        throw new LineSenderException("invalid port [port=").put(parsedPort).put("]");
                    }
                } catch (NumericException e) {
                    throw new LineSenderException("cannot parse a port from the address, use IPv4 address or a domain name")
                            .put(" [address=").put(address).put("]");
                }
                hostSansPort = address.subSequence(0, portIndex).toString();
            } else {
                hostSansPort = address.toString();
            }

            if (parsedPort != -1) {
                for (int i = 0, n = hosts.size(); i < n; i++) {
                    String storedHost = hosts.get(i);
                    if (Chars.equals(storedHost, hostSansPort)) {
                        if (ports.size() > i && ports.getQuick(i) == parsedPort) {
                            throw new LineSenderException("duplicated addresses are not allowed ")
                                    .put("[address=").put(address).put("]");
                        }
                    }
                }
                while (ports.size() < hosts.size()) {
                    ports.add(PORT_NOT_SET);
                }
                this.hosts.add(hostSansPort);
                this.ports.add(parsedPort);
            } else {
                this.hosts.add(hostSansPort);
            }
            return this;
        }

        /**
         * Advanced TLS configuration. Most users should not need to use this.
         *
         * @return instance of {@link AdvancedTlsSettings} to advanced TLS configuration
         */
        public AdvancedTlsSettings advancedTls() {
            if (LineSenderBuilder.this.trustStorePath != null) {
                throw new LineSenderException("custom trust store was already configured ")
                        .put("[path=").put(LineSenderBuilder.this.trustStorePath).put("]");
            }
            if (tlsValidationMode == TlsValidationMode.INSECURE) {
                throw new LineSenderException("TLS validation was already disabled");
            }
            return new AdvancedTlsSettings();
        }

        /**
         * Upper bound, in milliseconds, on establishing the TCP connection to a
         * QuestDB endpoint. When set, a connect that does not complete within
         * this budget is aborted (instead of riding the much longer OS-level
         * connect timeout). Applies to both HTTP/WebSocket transports. Default
         * is unset (0), which falls back to the OS connect timeout, or to
         * {@value QwpWebSocketSender#DEFAULT_BACKGROUND_CONNECT_TIMEOUT_MS} ms
         * with managed discovery.
         *
         * @param millis connect timeout in milliseconds; must be &gt; 0
         * @return this instance for method chaining
         */
        public LineSenderBuilder connectTimeoutMillis(int millis) {
            if (this.connectTimeoutMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("connect timeout was already configured ")
                        .put("[connect_timeout=").put(this.connectTimeoutMillis).put("]");
            }
            if (millis <= 0) {
                throw new LineSenderException("connect_timeout must be > 0: ").put(millis);
            }
            this.connectTimeoutMillis = millis;
            return this;
        }

        /**
         * Per-endpoint timeout on the WebSocket upgrade response read. Default
         * {@value QwpWebSocketSender#DEFAULT_AUTH_TIMEOUT_MS} ms.
         */
        public LineSenderBuilder authTimeoutMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException(
                        "auth_timeout_ms is only supported for WebSocket transport");
            }
            if (millis <= 0L) {
                throw new LineSenderException("auth_timeout_ms must be > 0: ").put(millis);
            }
            this.authTimeoutMillis = millis;
            return this;
        }

        /**
         * Set the maximum number of bytes per batch before auto-flushing.
         * <br>
         * This is only used when communicating over WebSocket transport.
         * <br>
         * Default value is 0, which disables byte-based auto-flush.
         *
         * @param bytes maximum bytes per batch
         * @return this instance for method chaining
         */
        public LineSenderBuilder autoFlushBytes(int bytes) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("auto flush bytes is only supported for WebSocket transport");
            }
            if (this.autoFlushBytes != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("auto flush bytes was already configured")
                        .put("[bytes=").put(this.autoFlushBytes).put("]");
            }
            if (bytes < 0) {
                throw new LineSenderException("auto flush bytes cannot be negative")
                        .put("[bytes=").put(bytes).put("]");
            }
            this.autoFlushBytes = bytes;
            return this;
        }

        /**
         * Set the interval in milliseconds at which the Sender automatically flushes its buffer.
         * <br>
         * It flushes the buffer even when the number of buffered rows is less than the value set by {@link #autoFlushRows(int)}.
         * This prevents rows from being locally buffered for too long when the rate of incoming data is low.
         * <p>
         * <strong>Important:</strong>This option does not cause the Sender to flush the buffer at regular intervals.
         * Auto-flushing is only triggered when calling {@link #atNow()}, {@link #at(Instant)} or {@link #at(long, ChronoUnit)}.
         * The Sender will not flush the buffer if no new rows are added even if the auto-flush interval has elapsed.
         * <p>
         * This is only used when communicating over HTTP and WebSocket transport, and it's illegal to call this method when
         * communicating over TCP or UDP transport.
         * <br>
         * You cannot set this value when auto-flush is disabled. See {@link #disableAutoFlush()}.
         * <br>
         * Default value is 1000 milliseconds for HTTP and 100 milliseconds for WebSocket.
         *
         * @param autoFlushIntervalMillis interval at which the Sender automatically flushes it's buffer in milliseconds.
         * @return this instance for method chaining
         */
        public LineSenderBuilder autoFlushIntervalMillis(int autoFlushIntervalMillis) {
            if (this.autoFlushIntervalMillis != PARAMETER_NOT_SET_EXPLICITLY && this.autoFlushIntervalMillis != Integer.MAX_VALUE) {
                throw new LineSenderException("auto flush interval was already configured ")
                        .put("[autoFlushIntervalMillis=").put(this.autoFlushIntervalMillis).put("]");
            }
            if (this.autoFlushIntervalMillis == Integer.MAX_VALUE && autoFlushIntervalMillis != Integer.MAX_VALUE) {
                throw new LineSenderException("cannot set auto flush interval when interval based auto-flush is already disabled");
            }
            if (autoFlushIntervalMillis <= 0) {
                throw new LineSenderException("auto flush interval cannot be negative ")
                        .put("[autoFlushIntervalMillis=").put(autoFlushIntervalMillis).put("]");
            }
            this.autoFlushIntervalMillis = autoFlushIntervalMillis;
            return this;
        }

        /**
         * Set the maximum number of rows that are buffered locally before they are automatically sent to a server.
         * <br>
         * This is only used when communicating over HTTP and WebSocket transport, and it's illegal to call this method when
         * communicating over TCP or UDP transport.
         * <br>
         * The Sender automatically flushes it's buffer when the number of accumulated rows reaches the configured value.
         * You must make sure that the buffer has sufficient capacity to accommodate all locally buffered data.
         * Otherwise, the Sender will throw an exception.
         * <br>
         * Setting this to 1 means that the Sender will send each row to a server immediately after it is added. This
         * effectively disables batching and may lead to a significant performance degradation.
         * <br>
         * Setting this to 0 disables row-based auto-flush. Interval-based auto-flush remains enabled.
         * <p>
         * You cannot set this value when auto-flush is disabled. See {@link #disableAutoFlush()}.
         *
         * @param autoFlushRows maximum number of rows that can be buffered locally before they are sent to a server.
         * @return this instance for method chaining
         * @see #flush()
         * @see #disableAutoFlush()
         * @see #maxBufferCapacity(int)
         * @see #autoFlushIntervalMillis(int)
         */
        public LineSenderBuilder autoFlushRows(int autoFlushRows) {
            if (this.autoFlushRows != PARAMETER_NOT_SET_EXPLICITLY && this.autoFlushRows != AUTO_FLUSH_DISABLED) {
                throw new LineSenderException("auto flush rows was already configured ")
                        .put("[autoFlushRows=").put(this.autoFlushRows).put("]");
            } else if (this.autoFlushRows == AUTO_FLUSH_DISABLED && autoFlushRows != AUTO_FLUSH_DISABLED) {
                throw new LineSenderException("cannot set auto flush rows when auto-flush is already disabled");
            }
            if (autoFlushRows < 0) {
                throw new LineSenderException("auto flush rows cannot be negative ")
                        .put("[autoFlushRows=").put(autoFlushRows).put("]");
            }
            this.autoFlushRows = autoFlushRows;
            return this;
        }

        /**
         * Configure capacity of an internal buffer.
         * <p>
         * When communicating over HTTP protocol this buffer size is treated as the initial buffer capacity. Buffer can
         * grow up to {@link #maxBufferCapacity(int)}. You should call {@link #flush()} to send buffered data to
         * a server. Otherwise, data will be sent automatically when number of buffered rows reaches {@link #autoFlushRows(int)}.
         * <br>
         * When communicating over TCP protocol this buffer size is treated as the maximum buffer capacity. The Sender
         * will automatically flush the buffer when it reaches this capacity.
         * <br>
         * WebSocket transport does not support configuring buffer capacity explicitly.
         *
         * @param bufferCapacity buffer capacity in bytes.
         * @return this instance for method chaining
         * @see Sender#flush()
         */
        public LineSenderBuilder bufferCapacity(int bufferCapacity) {
            if (protocol == PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("buffer capacity is not supported for WebSocket transport");
            }
            if (this.bufferCapacity != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("buffer capacity was already configured ")
                        .put("[capacity=").put(this.bufferCapacity).put("]");
            }
            if (bufferCapacity < 0) {
                throw new LineSenderException("buffer capacity cannot be negative ")
                        .put("[capacity=").put(bufferCapacity).put("]");
            }
            this.bufferCapacity = bufferCapacity;
            return this;
        }

        /**
         * Build a Sender instance. This method construct a Sender instance.
         * <br>
         * You are responsible for calling {@link #close()} when you no longer need the Sender instance.
         *
         * @return returns a configured instance of Sender.
         */
        public Sender build() {
            configureDefaults();
            validateParameters();

            NetworkFacade nf = NetworkFacadeImpl.INSTANCE;
            if (protocol == PROTOCOL_HTTP) {
                int actualAutoFlushRows = autoFlushRows == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_AUTO_FLUSH_ROWS : autoFlushRows;
                long actualMaxRetriesNanos = retryTimeoutMillis == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_MAX_RETRY_NANOS : retryTimeoutMillis * 1_000_000L;
                long actualMinRequestThroughput = minRequestThroughput == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_MIN_REQUEST_THROUGHPUT : minRequestThroughput;
                long actualAutoFlushIntervalMillis;
                if (autoFlushIntervalMillis == Integer.MAX_VALUE) {
                    actualAutoFlushIntervalMillis = Long.MAX_VALUE;
                } else {
                    actualAutoFlushIntervalMillis = TimeUnit.MILLISECONDS.toNanos(autoFlushIntervalMillis == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_AUTO_FLUSH_INTERVAL_MILLIS : autoFlushIntervalMillis);
                }
                ClientTlsConfiguration tlsConfig = null;
                if (tlsEnabled) {
                    assert trustStorePassword == null || trustStorePath != null;
                    tlsConfig = new ClientTlsConfiguration(trustStorePath, trustStorePassword, tlsValidationMode == TlsValidationMode.DEFAULT ? ClientTlsConfiguration.TLS_VALIDATION_MODE_FULL : ClientTlsConfiguration.TLS_VALIDATION_MODE_NONE);
                }
                return AbstractLineHttpSender.createLineSender(hosts, ports, httpPath, httpClientConfiguration, tlsConfig, actualAutoFlushRows, httpToken,
                        username, password, maxNameLength, actualMaxRetriesNanos, maxBackoffMillis, actualMinRequestThroughput, actualAutoFlushIntervalMillis, protocolVersion, httpTokenProvider);
            }

            if (protocol == PROTOCOL_WEBSOCKET) {
                if (tokenProviderSpec == null) {
                    return buildWebSocket(httpTokenProvider);
                }
                // token_provider: share the process-wide provider for this configuration. The lease is the
                // sender's from here on: released when the sender closes, or right here if build() fails.
                TokenProviderRegistry.Lease lease = TokenProviderRegistry.global().acquire(tokenProviderSpec);
                try {
                    QwpWebSocketSender sender = buildWebSocket(lease.provider());
                    sender.setCredentialLease(lease);
                    lease = null;
                    return sender;
                } finally {
                    if (lease != null) {
                        lease.close();
                    }
                }
            }

            if (protocol == PROTOCOL_UDP) {
                if (hosts.size() != 1 || ports.size() != 1) {
                    throw new LineSenderException("only a single address (host:port) is supported for UDP transport");
                }
                int sendToAddr = resolveIPv4(hosts.getQuick(0));
                int actualMaxDatagramSize = maxDatagramSize == PARAMETER_NOT_SET_EXPLICITLY
                        ? DEFAULT_MAX_DATAGRAM_SIZE : maxDatagramSize;
                int actualTtl = multicastTtl == PARAMETER_NOT_SET_EXPLICITLY ? 0 : multicastTtl;
                return new QwpUdpSender(nf, 0, sendToAddr, ports.getQuick(0), actualTtl, actualMaxDatagramSize);
            }

            assert protocol == PROTOCOL_TCP;

            if (hosts.size() != 1 || ports.size() != 1) {
                throw new LineSenderException("only a single address (host:port) is supported for TCP transport");
            }

            LineChannel channel = new PlainTcpLineChannel(nf, hosts.getQuick(0), ports.getQuick(0), bufferCapacity * 2);
            AbstractLineTcpSender sender;
            if (tlsEnabled) {
                DelegatingTlsChannel tlsChannel;
                try {
                    tlsChannel = new DelegatingTlsChannel(channel, trustStorePath, trustStorePassword, tlsValidationMode, hosts.getQuick(0));
                } catch (Throwable t) {
                    channel.close();
                    throw rethrow(t);
                }
                channel = tlsChannel;
            }
            try {
                switch (protocolVersion) {
                    case PROTOCOL_VERSION_V1:
                        sender = new LineTcpSenderV1(channel, bufferCapacity, maxNameLength);
                        break;
                    case PROTOCOL_VERSION_V2:
                        sender = new LineTcpSenderV2(channel, bufferCapacity, maxNameLength);
                        break;
                    case PROTOCOL_VERSION_V3:
                        sender = new LineTcpSenderV3(channel, bufferCapacity, maxNameLength);
                        break;
                    default:
                        throw new LineSenderException("unknown protocol version [version=").put(protocolVersion).put("]");
                }
            } catch (Throwable t) {
                channel.close();
                throw rethrow(t);
            }
            if (privateKey != null) {
                try {
                    sender.authenticate(keyId, privateKey);
                } catch (Throwable t) {
                    sender.close();
                    throw rethrow(t);
                } finally {
                    if (shouldDestroyPrivKey) {
                        try {
                            privateKey.destroy();
                        } catch (DestroyFailedException e) {
                            // not much we can do
                        }
                    }
                }
            }
            return sender;
        }

        /**
         * Minimum wall-clock time (millis) a symbol-dictionary catch-up CAP GAP must
         * persist before an orphan store-and-forward drainer quarantines its slot.
         * <p>
         * A cap gap means a symbol already accepted by one node is too large to
         * re-register on the node the sender just failed over to, because that node
         * advertises a smaller maximum batch size. On a homogeneous cluster this cannot
         * happen; it takes a heterogeneous or mid-roll cluster, or an operator lowering
         * the cap below existing data.
         * <p>
         * A foreground sender retries such a gap indefinitely because the larger-cap node
         * may simply be away. An orphan drainer may quarantine only once the gap has BOTH
         * recurred many times AND persisted for this long. Raise it for a cluster whose
         * rolling restarts take longer than the 5-minute default; set it to {@code 0} to
         * quarantine an orphan slot as soon as the retry count is exhausted.
         * <p>
         * WebSocket transport only.
         */
        public LineSenderBuilder catchUpCapGapMinEscalationWindowMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("catch_up_cap_gap_min_escalation_window_millis is only supported for WebSocket transport");
            }
            if (millis < 0) {
                throw new LineSenderException("catch_up_cap_gap_min_escalation_window_millis must be >= 0: ").put(millis);
            }
            this.catchUpCapGapMinEscalationWindowMillis = millis;
            return this;
        }

        /**
         * Enables periodic recycling (rebuilding) of the sender's symbol dictionary
         * once it reaches {@link #symbolDictResetThreshold(int)} distinct symbols,
         * so a long-lived sender's dictionary does not grow without bound.
         * <p>
         * The recycle itself runs at a {@code table()} call that finds the backlog
         * already acknowledged and the I/O loop holding a live connection. A
         * recycle armed longer than {@link #symbolDictResetMaxWaitMillis(long)}
         * without such a call pauses one {@code table()} call for up to that long
         * to drain the backlog (a call made while the loop is reconnecting skips
         * the pause); if the backlog still does not drain, the recycle stays armed
         * and under sustained saturation or a long outage may be deferred
         * indefinitely (see {@link Sender#resetSymbolDictionary()}).
         * <p>
         * Switching it off also disables the manual valve:
         * {@link Sender#resetSymbolDictionary()} becomes a permanent no-op,
         * because arming gates on this knob.
         * <p>
         * Switching it off removes the only bound on dictionary growth below
         * the hard cap ({@link io.questdb.client.cutlass.qwp.protocol.QwpConstants#MAX_SYMBOL_DICTIONARY_SIZE},
         * 2,000,000). Servers released before QuestDB 10.0.0 cap the
         * dictionary at 1,000,000 and reject anything beyond it as a terminal
         * parse error, so with the recycle off against a pre-10.0.0 server
         * keep symbol cardinality below 1M.
         * <p>
         * Default {@code true} (on). WebSocket transport only.
         */
        public LineSenderBuilder symbolDictReset(boolean enabled) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("symbol_dict_reset is only supported for WebSocket transport");
            }
            this.symbolDictReset = enabled;
            return this;
        }

        /**
         * Number of distinct symbols the sender's dictionary may accumulate before
         * {@link #symbolDictReset(boolean)} triggers a recycle. Each recycle raises
         * the effective bar to {@code max(threshold, 2 x dictionary size at the swap)},
         * capped at half of {@link QwpConstants#MAX_SYMBOL_DICTIONARY_SIZE} (1,000,000).
         * How often the sender recycles therefore depends on its live symbol set:
         * <ul>
         *   <li>a static set below 1,000,000 stops recycling after about
         *       {@code log2(set size / threshold)} recycles: four for 900,000 symbols
         *       at the default threshold;</li>
         *   <li>a set of 1,000,000 or more refills the fresh dictionary to the capped
         *       bar every time, so the sender recycles again at each 1,000,000 symbols
         *       it registers, for as long as it lives. Each recycle re-sends the symbol
         *       strings on a new connection. Against QuestDB 10.0.0 or later, a set that
         *       stays below {@link QwpConstants#MAX_SYMBOL_DICTIONARY_SIZE} avoids this
         *       with {@code symbolDictReset(false)};</li>
         *   <li>a set whose values keep changing registers new symbols without bound:
         *       the bar climbs to the cap and the sender then recycles the same way.</li>
         * </ul>
         * The bar never drops, a manual
         * {@link Sender#resetSymbolDictionary()} swap included. Must be greater than
         * {@code 0} and no larger than half of {@link QwpConstants#MAX_SYMBOL_DICTIONARY_SIZE}
         * (the re-arm floor's own cap): arming happens at a flush tail and the swap at the
         * next drained {@code table(...)} call, so a threshold nearer the protocol cap would
         * hit the cap error before any recycle could run.
         * <p>
         * Default {@code 100_000}. WebSocket transport only.
         */
        public LineSenderBuilder symbolDictResetThreshold(int threshold) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("symbol_dict_reset_threshold is only supported for WebSocket transport");
            }
            if (threshold <= 0 || threshold > QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE / 2) {
                throw new LineSenderException("symbol_dict_reset_threshold must be > 0 and <= ")
                        .put(QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE / 2).put(": ").put(threshold);
            }
            this.symbolDictResetThreshold = threshold;
            return this;
        }

        /**
         * Upper bound, in milliseconds, on how long a triggered symbol-dictionary
         * recycle stays armed before it may block the calling thread to force
         * progress. Once a recycle has been armed for longer than this window
         * without an opportunistic (idle) drain, the NEXT row-start call
         * ({@code table(...)}) that finds the I/O loop holding a live connection
         * BLOCKS the producing thread for up to this many millis waiting for the
         * outstanding backlog to drain, then recycles before returning; a row
         * start made while the loop is reconnecting skips the wait and leaves
         * the recycle armed. A producer that keeps frames in flight at every row
         * start never exposes a drained instant on its own; on a healthy link
         * the pause is about one acknowledgement round trip, because the paused
         * producer stops refilling the backlog. If the backlog still has not
         * drained by the deadline (a drop the loop has not observed yet, or a
         * producer that outruns the wire), that call gives up (logging a warning)
         * and the recycle stays armed for a later opportunistic retry. At most
         * one blocking wait happens per armed window, so a drop costs the
         * producer at most one bounded pause, and a timeout during that one wait
         * leaves the recycle waiting for a row start that finds the backlog
         * drained on its own.
         * <p>
         * {@code 0} disables blocking entirely (opportunistic-only): the recycle
         * then only ever runs when a {@code table(...)} call finds the backlog
         * already drained, and under sustained load it may be deferred
         * indefinitely. To detect a recycle that never finds its drained
         * instant, sample {@code QwpWebSocketSender.isResetArmed()} together
         * with {@code getSymbolDictEpoch()} and
         * {@code getSymbolDictResetStarvationTimeouts()}: armed staying
         * {@code true} while the epoch does not advance means no row start
         * observes a drained backlog, or the sender is between connections.
         * Either raise this value, or drain explicitly ({@code drain(...)}) at
         * a quiet point of your choosing.
         * <p>
         * The default is kept below the sender pool's acquire timeout: a pooled
         * sender inherits an armed recycle at give-back, and the next borrower
         * may pay this wait while holding its lease.
         * <p>
         * Default {@code 2_000}. WebSocket transport only.
         */
        public LineSenderBuilder symbolDictResetMaxWaitMillis(long maxWaitMillis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("symbol_dict_reset_max_wait_millis is only supported for WebSocket transport");
            }
            if (maxWaitMillis < 0) {
                throw new LineSenderException("symbol_dict_reset_max_wait_millis must be >= 0: ").put(maxWaitMillis);
            }
            if (maxWaitMillis > Long.MAX_VALUE / 1_000_000L) {
                throw new LineSenderException("symbol_dict_reset_max_wait_millis is out of range: ").put(maxWaitMillis);
            }
            this.symbolDictResetMaxWaitMillis = maxWaitMillis;
            return this;
        }

        /**
         * close() drain timeout in milliseconds. The sender's {@code close()}
         * method blocks up to this many millis waiting for the server to ACK
         * every batch already published into the engine before shutting down
         * the I/O loop. Default {@code 60000} (60 s) -- generous enough to
         * survive real-workload backlogs (slow consumers, catch-up replicas,
         * chunky payloads on small server send buffers) without silently
         * dropping unacked rows; callers that need a longer pre-close wait
         * for a specific submission can call
         * {@link Sender#drain(long)} explicitly before close().
         * <p>
         * Set to {@code 0} or {@code -1} to opt out — close() will not wait
         * at all (fast close). {@code Long.MAX_VALUE} waits without a limit. Pending data is then lost in memory mode and
         * recovered by the next sender in SF mode.
         * <p>
         * WebSocket transport only.
         */
        public LineSenderBuilder closeFlushTimeoutMillis(long timeoutMillis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("close_flush_timeout_millis is only supported for WebSocket transport");
            }
            this.closeFlushTimeoutMillis = timeoutMillis;
            return this;
        }

        /**
         * Sets the async listener invoked on every connection-state transition:
         * initial connect, primary failover, individual endpoint attempt
         * failures, the full address list being unreachable, and terminal
         * auth/budget rejections. The listener runs on a dedicated daemon
         * dispatcher thread, never on the I/O thread or producer thread; slow
         * listeners cannot stall publishing or reconnect. If the bounded inbox
         * fills up, surplus events are dropped (visible via
         * {@code QwpWebSocketSender.getDroppedConnectionNotifications()}).
         *
         * <p>WebSocket transport only; setting on other transports throws.
         *
         * @param listener the listener; {@code null} resets to the loud-not-silent default
         * @return this instance for method chaining
         */
        public LineSenderBuilder connectionListener(io.questdb.client.SenderConnectionListener listener) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("connection_listener is only supported for WebSocket transport");
            }
            this.connectionListener = listener;
            return this;
        }

        /**
         * Sets the bounded inbox capacity used by the async connection-event
         * dispatcher. When the inbox fills up, additional events are dropped
         * and counted. Default 64.
         *
         * <p>WebSocket transport only; setting on other transports throws.
         *
         * @param capacity must be {@code >= 1}
         * @return this instance for method chaining
         */
        public LineSenderBuilder connectionListenerInboxCapacity(int capacity) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("connection_listener_inbox_capacity is only supported for WebSocket transport");
            }
            if (capacity < 1) {
                throw new LineSenderException("connection_listener_inbox_capacity must be >= 1, was " + capacity);
            }
            this.connectionListenerInboxCapacity = capacity;
            return this;
        }

        /**
         * Disables automatic flushing of buffered data.
         * <p>
         * The Sender buffers data locally before flushing it to a server. This method disables automatic flushing, requiring
         * explicit invocation of {@link #flush()} to send buffered data to the server. It also disables automatic flushing
         * upon closing. This grants fine control over batching behavior.
         * <br>
         * The QuestDB server processes a batch as a single transaction, provided all rows in the batch target the same table.
         * Therefore, you can use this method to explicitly control transaction boundaries and ensure atomic processing of all
         * data in a batch. To maintain atomicity, ensure that all data in a batch is sent to the same table.
         * <p>
         * It is essential to ensure the maximum buffer capacity is sufficient to accommodate all locally buffered data.
         * <p>
         * This method should only be used when communicating via the HTTP protocol. Calling this method is illegal when
         * communicating over the TCP or WebSocket protocol. On WebSocket, {@code auto_flush_interval=off} turns off
         * only the time-based trigger.
         *
         * @return this instance for method chaining
         * @see #autoFlushRows(int)
         * @see #maxBufferCapacity(int)
         */
        public LineSenderBuilder disableAutoFlush() {
            if (this.autoFlushRows != PARAMETER_NOT_SET_EXPLICITLY && this.autoFlushRows != AUTO_FLUSH_DISABLED) {
                throw new LineSenderException("auto flush rows was already configured ")
                        .put("[autoFlushRows=").put(this.autoFlushRows).put("]");
            }
            if (this.autoFlushIntervalMillis != PARAMETER_NOT_SET_EXPLICITLY && this.autoFlushIntervalMillis != Integer.MAX_VALUE) {
                throw new LineSenderException("auto flush interval was already configured ")
                        .put("[autoFlushIntervalMillis=").put(this.autoFlushIntervalMillis).put("]");
            }

            this.autoFlushRows = AUTO_FLUSH_DISABLED;
            this.autoFlushIntervalMillis = Integer.MAX_VALUE;
            this.autoFlushDisabled = true;
            return this;
        }

        /**
         * Sets the async listener observing background orphan-slot drainer
         * events: per-attempt durable-ack capability-gap retries
         * ({@code onDurableAckUnavailable}), transient all-replica failover
         * windows ({@code onPrimaryUnavailable}), and the eventual escalation
         * to a {@code .failed} sentinel
         * ({@code onDurableAckPersistentFailure}). The listener runs on the
         * drainers' own threads, so it must be thread-safe and must not block
         * — hand off to a queue or metrics sink and return. Only meaningful
         * when {@link #drainOrphans(boolean)} is enabled.
         *
         * <p>WebSocket transport only; setting on other transports throws.
         *
         * @param listener the listener; {@code null} keeps the default (no listener)
         * @return this instance for method chaining
         */
        public LineSenderBuilder drainerListener(
                io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerListener listener) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("drainer_listener is only supported for WebSocket transport");
            }
            this.drainerListener = listener;
            return this;
        }

        /**
         * Opt in to adopting sibling slots under {@code <sf_dir>/*} at
         * startup that hold unacked data left behind by a crashed sender or
         * a different sender_id. Default {@code false}. WebSocket only;
         * requires {@code sf_dir} to be set.
         * <p>
         * On startup, after the foreground sender has acquired its own slot
         * lock, the scan walks every sibling slot directory and dispatches a
         * background drainer for each candidate orphan. Each drainer takes
         * the slot's exclusive lock, replays the slot's unacked frames over
         * its own WebSocket connection to the same target, and unlinks the
         * slot once fully drained. Concurrency is capped by
         * {@link #maxBackgroundDrainers(int)} (default {@code 4}).
         * <p>
         * Slots flagged with the {@code .failed} sentinel are skipped
         * (manual reset required), and the foreground sender's own slot is
         * never adopted.
         * <p>
         * Close-latency note: {@code close()} stops adopted drainers. A
         * drainer still connecting (e.g. during an outage) is stop-signaled
         * immediately, which also breaks a connect that blocks, and exits
         * within ~50ms; a drainer actively replaying frames is given a ~2.5s
         * grace window to finish, plus a 0.5s stop window — so
         * {@code close()} may take up to ~3s while orphan drainers are in
         * flight. A drainer in a wait that nothing breaks, such as a host
         * name lookup or a token provider's request to an identity provider,
         * is then abandoned to exit on its own daemon thread, and its slot
         * stays locked until it does.
         * Un-drained slots stay on disk and are re-adopted by the next
         * sender that enables {@code drain_orphans}.
         */
        public LineSenderBuilder drainOrphans(boolean enabled) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("drain_orphans is only supported for WebSocket transport");
            }
            this.drainOrphans = enabled;
            return this;
        }

        /**
         * Cadence (in millis) at which the SF cursor I/O loop sends a
         * keepalive PING while waiting on STATUS_DURABLE_ACK frames. The
         * server only flushes pending durable-ack frames in response to
         * inbound recv events, so an idle opted-in client needs to prod
         * the server periodically. Effective only when
         * {@link #requestDurableAck(boolean) request_durable_ack=on}.
         * <p>
         * Pass {@code 0} or negative to disable it. The idle PING
         * ({@link #keepaliveIntervalMillis(long)}) is separate.
         * <p>
         * Default
         * {@value io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop#DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS}
         * ms. WebSocket transport only.
         */
        public LineSenderBuilder durableAckKeepaliveIntervalMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException(
                        "durable_ack_keepalive_interval_millis is only supported for WebSocket transport");
            }
            this.durableAckKeepaliveIntervalMillis = millis;
            return this;
        }

        /**
         * Configure authentication. This is needed when QuestDB server required clients to authenticate.
         * <br>
         * This is only used when communicating over TCP transport, and it's illegal to call this method when
         * communicating over HTTP transport.
         *
         * @param keyId keyId the client will send to a server.
         * @return an instance of {@link AuthBuilder}. As to finish authentication configuration.
         * @see #httpToken(String)
         * @see #httpUsernamePassword(String, String)
         */
        public LineSenderBuilder.AuthBuilder enableAuth(String keyId) {
            if (this.keyId != null) {
                throw new LineSenderException("authentication keyId was already configured ")
                        .put("[keyId=").put(ConfigErrorText.freeText(this.keyId)).put("]");
            }
            if (Chars.isBlank(keyId)) {
                throw new LineSenderException("keyId cannot be empty nor null");
            }
            this.keyId = keyId;
            return new LineSenderBuilder.AuthBuilder();
        }

        /**
         * Instruct a client to use TLS when connecting to a QuestDB server
         *
         * @return this instance for method chaining.
         */
        public LineSenderBuilder enableTls() {
            if (tlsEnabledExplicitly) {
                throw new LineSenderException("tls was already enabled");
            }
            tlsEnabled = true;
            tlsEnabledExplicitly = true;
            return this;
        }

        /**
         * Sets the async error handler invoked for every server-side rejection.
         * The handler runs on a dedicated daemon dispatcher thread, never on the
         * I/O thread or producer thread. Slow handlers do not stall publishing;
         * if the bounded inbox fills up, surplus notifications are dropped
         * (visible via {@code QwpWebSocketSender.getDroppedErrorNotifications()}).
         *
         * <p>WebSocket transport only; setting on other transports throws.
         *
         * @param handler the handler; {@code null} resets to the loud-not-silent default
         * @return this instance for method chaining
         */
        public LineSenderBuilder errorHandler(io.questdb.client.SenderErrorHandler handler) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("error_handler is only supported for WebSocket transport");
            }
            this.errorHandler = handler;
            return this;
        }

        /**
         * Sets the bounded inbox capacity used by the async error dispatcher.
         * When the inbox fills up, additional notifications are dropped and
         * counted. Default 256.
         *
         * <p>WebSocket transport only; setting on other transports throws.
         *
         * @param capacity must be {@code >= 16} (sf-client.md section 4.4).
         *                 The floor exists because overflow drops the oldest
         *                 entry and watermarks are monotonic, so the inbox
         *                 must be wide enough to keep a useful trailing
         *                 window of categories under bursty errors.
         * @return this instance for method chaining
         */
        public LineSenderBuilder errorInboxCapacity(int capacity) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("error_inbox_capacity is only supported for WebSocket transport");
            }
            if (capacity < MIN_ERROR_INBOX_CAPACITY) {
                throw new LineSenderException("error_inbox_capacity must be >= "
                        + MIN_ERROR_INBOX_CAPACITY + ", was " + capacity);
            }
            this.errorInboxCapacity = capacity;
            return this;
        }

        /**
         * Path component of the HTTP URL.
         * <br>
         * This is only used when communicating over HTTP transport.
         *
         * @param path HTTP path
         * @return this instance for method chaining
         */
        public LineSenderBuilder httpPath(String path) {
            if (protocol == PROTOCOL_TCP) {
                throw new LineSenderException("HTTP path is not supported for TCP protocol");
            }
            if (protocol == PROTOCOL_UDP) {
                throw new LineSenderException("HTTP path is not supported for UDP transport");
            }
            if (protocol == PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("HTTP path is not supported for WebSocket protocol");
            }
            if (this.httpPath != null) {
                throw new LineSenderException("path was already configured");
            }
            if (Chars.isBlank(path)) {
                throw new LineSenderException("path cannot be empty nor null");
            }
            if (!Chars.startsWith(path, '/')) {
                throw new LineSenderException("the path has to start with '/'");
            }
            this.httpPath = path;
            return this;
        }

        /**
         * Sets the HTTP path for auto-detecting the line protocol version when #protocolVersion is not explicitly set.
         * <ul>
         *   <li>only for HTTP transport.</li>
         *   <li>Mandatory when the server uses a <b>non-default</b> {@code http.context.settings} configuration.</li>
         * </ul>
         *
         * <b>Example:</b> If the server configures {@code http.context.settings=/custom/settings},
         * call {@code httpSettingPath("/custom/settings")}.
         * <p>
         * This is only used when communicating over HTTP transport.
         *
         * @param path The HTTP path to query for server protocol settings. Must:
         *             <ul>
         *               <li>Start with '/'</li>
         *               <li>Match the server's {@code http.context.settings} value if non-default</li>
         *             </ul>
         * @return this instance for method chaining
         */
        @SuppressWarnings("unused")
        public LineSenderBuilder httpSettingPath(String path) {
            if (protocol == PROTOCOL_TCP) {
                throw new LineSenderException("HTTP settings path is not supported for TCP protocol");
            }
            if (protocol == PROTOCOL_UDP) {
                throw new LineSenderException("HTTP settings path is not supported for UDP transport");
            }
            if (protocol == PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("HTTP settings path is not supported for WebSocket protocol");
            }
            if (this.httpSettingsPath != null) {
                throw new LineSenderException("the path was already configured");
            }
            if (Chars.isBlank(path)) {
                throw new LineSenderException("the path cannot be empty nor null");
            }
            if (!Chars.startsWith(path, '/')) {
                throw new LineSenderException("the path has to start with '/'");
            }
            this.httpSettingsPath = path;
            return this;
        }

        /**
         * Set timeout is milliseconds for HTTP requests.
         * <br>
         * This is only used when communicating over HTTP transport, and it's illegal to call this method when
         * communicating over TCP transport.
         *
         * @param httpTimeoutMillis timeout is milliseconds for HTTP requests.
         * @return this instance for method chaining
         */
        public LineSenderBuilder httpTimeoutMillis(int httpTimeoutMillis) {
            if (this.httpTimeout != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("HTTP timeout was already configured ")
                        .put("[timeout=").put(this.httpTimeout).put("]");
            }
            if (httpTimeoutMillis < 1) {
                throw new LineSenderException("HTTP timeout must be positive ")
                        .put("[timeout=").put(httpTimeoutMillis).put("]");

            }
            this.httpTimeout = httpTimeoutMillis;
            return this;
        }

        /**
         * Use HTTP Authentication token.
         * <br>
         * This is only used when communicating over HTTP and WebSocket transport, and it's illegal to
         * call this method when communicating over TCP or UDP transport.
         *
         * @param token HTTP authentication token
         * @return this instance for method chaining
         */
        public LineSenderBuilder httpToken(String token) {
            if (this.tokenProviderSpec != null) {
                throw new LineSenderException("token cannot be combined with token_provider");
            }
            if (this.username != null) {
                throw new LineSenderException("authentication username was already configured ")
                        .put("[username=").put(ConfigErrorText.freeText(this.username)).put("]");
            }
            if (this.httpToken != null) {
                throw new LineSenderException("token was already configured");
            }
            if (this.httpTokenProvider != null) {
                throw new LineSenderException("token provider was already configured");
            }
            if (Chars.isBlank(token)) {
                throw new LineSenderException("token cannot be empty nor null");
            }
            this.httpToken = token;
            return this;
        }

        /**
         * Supplies the HTTP authentication token from a provider queried as the sender builds each request,
         * instead of a fixed {@link #httpToken(String) token} captured once, so a long-lived sender follows
         * token refreshes - e.g. an OIDC device-flow token: {@code .httpTokenProvider(auth::getToken)}.
         * <br>
         * Over HTTP the provider is not called at build time: the first call happens when the first row is
         * started, then once per flush. Over WebSocket it depends on whether the initial connect is eager.
         * With an EAGER initial connect (the default, and any {@code initial_connect_retry} other than
         * {@code async}) the handshake runs during {@code build()} and queries the provider for it: once per
         * connect attempt, plus once more when an endpoint rejects the token with {@code 401} (see
         * {@link HttpTokenProvider#onTokenRejected(CharSequence, int)});
         * under {@code lazy_connect=true} - or {@code initial_connect_retry=async} - the ingest side connects
         * asynchronously, so {@code build()} pulls nothing and a provider failure surfaces through the error
         * inbox rather than from {@code build()}. Either way the provider is queried again once per reconnect
         * handshake, so a refreshed token is presented each time the link is (re)established; an
         * already-established WebSocket is not re-authenticated mid-stream. The two transports differ in
         * mechanism but both keep the producer alive across a sustained token outage: over HTTP a failed pull
         * leaves the request token-pending and is retried on the next row; over WebSocket an EAGER initial
         * handshake fails {@code build()} when no token can be obtained - at once in
         * {@link InitialConnectMode#OFF} mode, and in {@link InitialConnectMode#SYNC} mode only after retrying a
         * retryable {@link io.questdb.client.cutlass.auth.TokenUnavailableException} within
         * {@code reconnect_max_duration_millis} - after which a pull that keeps failing on later reconnects is
         * retried indefinitely, with the buffered rows held in store-and-forward, until a token is available
         * again. A token outage does not terminate a running WebSocket sender, just as a persistent transport
         * reconnect failure does not (store-and-forward Invariant B): an application that prefers a hard failure
         * watches {@link Sender#health()} or its error handler, and closes the sender itself.
         * <br>
         * Over HTTP the token is pulled once per request and written into the request buffer ahead of the
         * buffered rows, so a token refresh is picked up on the next new batch after a successful flush. A
         * failed flush preserves the buffer - token included - for a later retry and re-sends it verbatim
         * rather than re-pulling the token, so a flush that keeps failing until the already-pulled token
         * expires is then rejected (for example a {@code 401}); recover by discarding the buffered rows (close
         * and rebuild the sender) so the next request pulls a fresh token.
         * <br>
         * A lazily-signing-in provider can therefore be wired before the interactive sign-in completes over HTTP,
         * where the first pull is deferred to the first row, and over WebSocket under {@code lazy_connect=true}
         * (or {@code initial_connect_retry=async}), where nothing is pulled at build time either. What does
         * require a token up front is an EAGER WebSocket connect: its initial handshake pulls one during
         * {@code build()}, so that {@code build()} (or, over HTTP, the first row) fails when none can be
         * obtained. Running on the send/flush and reconnect paths, the provider must
         * return promptly and must not block on interactive input (see {@link HttpTokenProvider}). Supported
         * over HTTP and WebSocket transport, and mutually exclusive with {@link #httpToken(String)} and
         * {@link #httpUsernamePassword(String, String)}.
         *
         * @param httpTokenProvider supplies the current HTTP authentication token
         * @return this instance for method chaining
         */
        public LineSenderBuilder httpTokenProvider(HttpTokenProvider httpTokenProvider) {
            if (this.tokenProviderSpec != null) {
                throw new LineSenderException("an application-supplied token provider cannot be combined with "
                        + "token_provider in the configuration");
            }
            if (this.username != null) {
                throw new LineSenderException("authentication username was already configured ")
                        .put("[username=").put(ConfigErrorText.freeText(this.username)).put("]");
            }
            if (this.httpToken != null) {
                throw new LineSenderException("token was already configured");
            }
            if (this.httpTokenProvider != null) {
                throw new LineSenderException("token provider was already configured");
            }
            if (httpTokenProvider == null) {
                throw new LineSenderException("token provider cannot be null");
            }
            this.httpTokenProvider = httpTokenProvider;
            return this;
        }

        /**
         * Use username and password for authentication when communicating over HTTP or WebSocket protocol.
         * <br>
         * This is only used when communicating over HTTP and WebSocket transport, and it's illegal to call this method when
         * communicating over TCP or UDP transport.
         *
         * @param username username
         * @param password password
         * @return this instance for method chaining
         * @see #httpToken(String)
         */
        public LineSenderBuilder httpUsernamePassword(String username, String password) {
            if (this.tokenProviderSpec != null) {
                throw new LineSenderException("username/password cannot be combined with token_provider");
            }
            if (this.username != null) {
                throw new LineSenderException("authentication username was already configured ")
                        .put("[username=").put(ConfigErrorText.freeText(this.username)).put("]");
            }
            if (Chars.isBlank(username)) {
                throw new LineSenderException("username cannot be empty nor null");
            }
            if (Chars.isBlank(password)) {
                throw new LineSenderException("password cannot be empty nor null");
            }
            if (httpToken != null) {
                throw new LineSenderException("token authentication is already configured");
            }
            if (httpTokenProvider != null) {
                throw new LineSenderException("token provider authentication is already configured");
            }
            this.username = username;
            this.password = password;
            return this;
        }

        /**
         * Three-way control over initial-connect behavior — see
         * {@link InitialConnectMode} for the value semantics, including
         * the default-resolution rule when this method is not called.
         * Calling this pins the mode and suppresses the implicit upgrade
         * to SYNC that otherwise fires when a {@code reconnect_*} knob is
         * tuned. WebSocket transport only. Replaces
         * {@link #initialConnectRetry(boolean)} for users who want the
         * {@link InitialConnectMode#ASYNC} mode.
         */
        public LineSenderBuilder initialConnectMode(InitialConnectMode mode) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("initial_connect_mode is only supported for WebSocket transport");
            }
            if (mode == null) {
                throw new LineSenderException("initial_connect_mode cannot be null");
            }
            this.initialConnectMode = mode;
            return this;
        }

        /**
         * Opt in to retrying the initial connect with backoff on the calling
         * thread, bounded by the configured reconnect cap. Set true if your
         * deployment expects the server to come up shortly after the sender.
         * Auth failures (HTTP 401/403/non-101) stay terminal in this SYNC mode.
         * <p>
         * When this method is not called, the resolution rule documented
         * on {@link InitialConnectMode} applies: SYNC implicitly when any
         * {@code reconnect_*} knob was tuned, otherwise OFF. Calling this
         * with either {@code true} or {@code false} pins the mode and
         * suppresses the implicit upgrade.
         * <p>
         * For non-blocking startup (the producer thread returns immediately
         * and the I/O thread retries in the background), use
         * {@link #initialConnectMode(InitialConnectMode)} with
         * {@link InitialConnectMode#ASYNC}.
         *
         * @deprecated Superseded by {@link #initialConnectMode(InitialConnectMode)},
         * which exposes the third {@link InitialConnectMode#ASYNC} mode this
         * boolean cannot reach. {@code initialConnectRetry(true)} is equivalent to
         * {@code initialConnectMode(InitialConnectMode.SYNC)};
         * {@code initialConnectRetry(false)} is equivalent to
         * {@code initialConnectMode(InitialConnectMode.OFF)}.
         */
        @Deprecated
        public LineSenderBuilder initialConnectRetry(boolean enabled) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("initial_connect_retry is only supported for WebSocket transport");
            }
            this.initialConnectMode = enabled ? InitialConnectMode.SYNC : InitialConnectMode.OFF;
            return this;
        }

        /**
         * Cadence (in millis) of the keepalive PING the SF cursor I/O loop
         * sends once nothing has gone out on the connection for this long.
         * It stops load balancers, proxies, firewalls and NAT gateways (an
         * AWS ALB closes idle connections after 60 s by default), and the
         * server's own idle timeout, from closing a quiet connection, which
         * would otherwise cost a reconnect each time.
         * <p>
         * Off by default; opt in with a positive value ({@code 30000} suits
         * an AWS ALB). {@code 0} or negative disables it. Background orphan
         * drainers ({@link #drainOrphans(boolean)}) never send it. WebSocket
         * transport only.
         */
        public LineSenderBuilder keepaliveIntervalMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("keepalive_interval_millis is only supported for WebSocket transport");
            }
            this.keepaliveIntervalMillis = millis;
            return this;
        }

        /**
         * Configures Seam 2 managed failover discovery for WebSocket QWP transport.
         *
         * <p>Every new connection and reconnect performs a fresh quorum-linearizable lookup via
         * {@link ManagedDiscoveryClient#lookupFresh(long)} (never falling back to cached routes),
         * enforces direct TLS ({@code wss://}), validates canonical {@code X-QWP-Managed-Format}
         * and {@code X-QWP-Managed-Binding} headers before sending application bytes, and requires
         * replicated {@code STATUS_DURABLE_ACK} ({@code request_durable_ack=on}).
         */
        public LineSenderBuilder managedDiscovery(ManagedDiscoveryClient discoveryClient) {
            return managedDiscovery(discoveryClient, 5_000L);
        }

        public LineSenderBuilder managedDiscovery(ManagedDiscoveryClient discoveryClient, long lookupTimeoutMillis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("managedDiscovery is only supported for WebSocket transport");
            }
            if (discoveryClient == null) {
                throw new LineSenderException("managedDiscovery client cannot be null");
            }
            if (managedDiscoveryConnectConfig != null) {
                throw new LineSenderException("cannot combine managedDiscovery(connectString) with managedDiscovery(ManagedDiscoveryClient)");
            }
            if (lookupTimeoutMillis <= 0L) {
                throw new LineSenderException("managedLookupTimeoutMillis must be > 0: ").put(lookupTimeoutMillis);
            }
            this.protocol = PROTOCOL_WEBSOCKET;
            this.managedDiscoveryClient = discoveryClient;
            this.managedLookupTimeoutMillis = lookupTimeoutMillis;
            this.tlsEnabled = true;
            return this;
        }

        /**
         * Configures Seam 2 managed failover discovery from a discovery-only {@code wss::discovery=...;}
         * connect string (matching {@code managed_types::QwpDiscoveryConnectConfig}, capped at 4,096 UTF-8 bytes).
         * <p>
         * Parses and validates the discovery connect string, PEM roots/cert/key, and single-SAN automatic
         * {@code X-QuestDB-Identity} extraction immediately at config time before any socket is opened.
         * <p>
         * Only the 13 coordinator discovery keys are accepted here; passing a unified QWP connect string
         * that also carries data-plane options ({@code failover}, {@code request_durable_ack}, {@code sf_dir},
         * {@code username}, {@code password}, {@code token}, etc.) fails closed with
         * {@link ManagedDiscoveryConfigException.ErrorKind#DATA_PLANE_KEY_NOT_ALLOWED} rather than silently
         * ignoring those options. Use {@link Sender#fromConfig(CharSequence)} or {@link Sender#builder(CharSequence)}
         * for unified QWP connect strings.
         */
        public LineSenderBuilder managedDiscovery(CharSequence connectString) {
            return managedDiscovery(connectString, 5_000L);
        }

        /**
         * Configures Seam 2 managed failover discovery from a discovery-only {@code wss::discovery=...;}
         * connect string with an explicit per-lookup timeout. Rejects QWP data-plane keys fail-closed;
         * use {@link Sender#fromConfig(CharSequence)} or {@link Sender#builder(CharSequence)} for unified
         * connect strings.
         */
        public LineSenderBuilder managedDiscovery(CharSequence connectString, long lookupTimeoutMillis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("managedDiscovery is only supported for WebSocket transport");
            }
            if (managedDiscoveryClient != null) {
                throw new LineSenderException("cannot combine managedDiscovery(connectString) with managedDiscovery(ManagedDiscoveryClient)");
            }
            if (lookupTimeoutMillis <= 0L) {
                throw new LineSenderException("managedLookupTimeoutMillis must be > 0: ").put(lookupTimeoutMillis);
            }
            DiscoveryConnectConfig parsed = DiscoveryConnectConfig.parse(connectString);
            // Fail closed immediately on unreadable PEM files, 0 SANs, >1 SANs without explicit
            // discovery_identity=<san>;, or mismatched explicit identity before any socket is opened.
            CoordinatorDiscoveryConfig.fromConnectString(parsed, managedStorageNamespace, managedDatabaseId);
            this.protocol = PROTOCOL_WEBSOCKET;
            this.managedDiscoveryConnectConfig = parsed;
            this.managedLookupTimeoutMillis = lookupTimeoutMillis;
            this.tlsEnabled = true;
            return this;
        }

        /**
         * Injects a shared non-owning {@link ManagedDiscoveryClient} (owned by {@code QuestDBImpl}'s
         * {@code SharedDiscoveryHub}), replacing per-sender discovery client creation while keeping
         * all other parsed connect-string options ({@code tls_roots}, credentials, SF, etc.).
         */
        public LineSenderBuilder useSharedManagedDiscovery(ManagedDiscoveryClient sharedClient) {
            if (sharedClient == null) {
                throw new LineSenderException("shared managedDiscovery client cannot be null");
            }
            if (protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("managedDiscovery is only supported for WebSocket transport");
            }
            // Preserve effective QWP tls_roots from discovery_tls_roots fallback before clearing connectConfig.
            if (this.trustStorePath == null && this.managedDiscoveryConnectConfig != null) {
                this.trustStorePath = this.managedDiscoveryConnectConfig.effectiveQwpTlsRoots();
            }
            this.managedDiscoveryConnectConfig = null;
            this.managedDiscoveryClient = sharedClient;
            this.tlsEnabled = true;
            return this;
        }

        /**
         * Pins the expected {@code storage_namespace} ({@code sha256:<64-hex>}) when using
         * {@link #managedDiscovery(CharSequence)}.
         * {@link #build()} refuses it without a managed connect string, because nothing would check it.
         */
        public LineSenderBuilder managedStorageNamespace(String storageNamespace) {
            this.managedStorageNamespace = storageNamespace;
            return this;
        }

        /**
         * Pins the expected {@code database_id} (canonical lowercase UUID) when using
         * {@link #managedDiscovery(CharSequence)}.
         * {@link #build()} refuses it without a managed connect string, because nothing would check it.
         */
        public LineSenderBuilder managedDatabaseId(String databaseId) {
            this.managedDatabaseId = databaseId;
            return this;
        }

        /**
         * Cap on concurrent background drainer threads when
         * {@link #drainOrphans(boolean)} is on. Default {@code 4}. Each
         * drainer carries one segment-manager thread + one I/O thread +
         * one socket, so users running many senders per JVM should set
         * this low.
         */
        public LineSenderBuilder maxBackgroundDrainers(int n) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("max_background_drainers is only supported for WebSocket transport");
            }
            if (n < 0) {
                throw new LineSenderException("max_background_drainers must be >= 0: ").put(n);
            }
            this.maxBackgroundDrainers = n;
            return this;
        }

        /**
         * Configures the maximum backoff time between retry attempts when the Sender encounters recoverable errors.
         * <br>
         * This setting is applicable only when communicating over the HTTP transport, and it is illegal to invoke this
         * method when communicating over the TCP transport.
         * <p>
         * The Sender uses exponential backoff with jitter for retry operations. The backoff time starts at a small value
         * and doubles with each retry attempt, up to the maximum value specified here. This helps prevent overwhelming
         * the server during temporary outages while still providing quick recovery when the service becomes available again.
         * <p>
         * This parameter works in conjunction with {@link #retryTimeoutMillis(int)}. While retryTimeoutMillis sets
         * the total time the Sender will spend retrying, maxBackoffMillis controls the maximum delay between individual
         * retry attempts.
         * <p>
         * Setting this value to zero effectively disables the backoff mechanism, causing retries to occur with minimal
         * delay (though some small jitter is still applied).
         * <p>
         * Default value: 1,000 milliseconds (1 second).
         *
         * @param maxBackoffMillis the maximum backoff time between retry attempts in milliseconds.
         * @return this instance, enabling method chaining.
         * @throws LineSenderException if maxBackoffMillis is negative, if this method is called for TCP protocol,
         *                             or if maxBackoffMillis was already configured.
         */
        public LineSenderBuilder maxBackoffMillis(int maxBackoffMillis) {
            if (this.maxBackoffMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("max backoff was already configured ")
                        .put("[maxBackoffMillis=").put(this.maxBackoffMillis).put("]");
            }
            if (maxBackoffMillis < 0) {
                throw new LineSenderException("max backoff cannot be negative ")
                        .put("[maxBackoffMillis=").put(maxBackoffMillis).put("]");
            }
            if (protocol == PROTOCOL_TCP) {
                throw new LineSenderException("max backoff is not supported for TCP protocol");
            }
            this.maxBackoffMillis = maxBackoffMillis;
            return this;
        }

        /**
         * Set the maximum local buffer capacity in bytes.
         * <br>
         * This is a hard limit on the maximum buffer capacity. The buffer cannot grow beyond this limit and Sender
         * will throw an exception if you try to accommodate more data in the buffer. To prevent this from happening
         * you should call {@link #flush()} periodically or set {@link #autoFlushRows(int)} to make sure that
         * Sender will flush the buffer automatically before it reaches the maximum capacity.
         * <br>
         * This is only used when communicating over HTTP transport since TCP transport uses a fixed buffer size.
         * <br>
         * Default value: 100 MB
         *
         * @param maximumBufferCapacity maximum buffer capacity in bytes.
         * @return this instance for method chaining
         */
        public LineSenderBuilder maxBufferCapacity(int maximumBufferCapacity) {
            if (protocol == PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("maximum buffer capacity is not supported for WebSocket transport");
            }
            if (maximumBufferCapacity < DEFAULT_BUFFER_CAPACITY) {
                throw new LineSenderException("maximum buffer capacity cannot be less than initial buffer capacity ")
                        .put("[maximumBufferCapacity=").put(maximumBufferCapacity)
                        .put(", initialBufferCapacity=").put(DEFAULT_BUFFER_CAPACITY)
                        .put("]");
            }
            this.maximumBufferCapacity = maximumBufferCapacity;
            return this;
        }

        /**
         * Set the maximum datagram size in bytes for UDP transport. Only valid for UDP transport.
         * <br>
         * The practical limit depends on the network MTU (typically 1500 bytes for Ethernet).
         * <br>
         * Default value: 1400 bytes
         *
         * @param maxDatagramSize maximum datagram size in bytes
         * @return this instance for method chaining
         */
        public LineSenderBuilder maxDatagramSize(int maxDatagramSize) {
            if (this.maxDatagramSize != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("max datagram size was already configured ")
                        .put("[maxDatagramSize=").put(this.maxDatagramSize).put("]");
            }
            if (maxDatagramSize < 1) {
                throw new LineSenderException("max datagram size must be positive ")
                        .put("[maxDatagramSize=").put(maxDatagramSize).put("]");
            }
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_UDP) {
                throw new LineSenderException("max datagram size is only supported for UDP transport");
            }
            this.maxDatagramSize = maxDatagramSize;
            return this;
        }

        /**
         * Set the maximum length of a table or column name in bytes.
         * Matches the `cairo.max.file.name.length` setting in the server.
         * The default is 127 bytes.
         * If running over HTTP and protocol version 2 is auto-negotiated, this
         * value is picked up from the server.
         */
        public LineSenderBuilder maxNameLength(int maxNameLength) {
            if (this.maxNameLength != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("max name length was already configured ")
                        .put("[max_name_len=").put(this.maxNameLength).put("]");
            }
            if (maxNameLength < 16) {
                throw new LineSenderException("max_name_len must be at least 16 bytes ")
                        .put("[max_name_len=").put(maxNameLength).put("]");
            }
            this.maxNameLength = maxNameLength;
            return this;
        }

        /**
         * Minimum expected throughput in bytes per second for HTTP requests.
         * <br>
         * If the throughput is lower than this value, the connection will time out.
         * The value is expressed as a number of bytes per second. This is used to calculate additional request timeout,
         * on top of {@link #httpTimeoutMillis(int)}
         * <br>
         * This is useful when you are sending large batches of data, and you want to ensure that the connection
         * does not time out while sending the batch. Setting this to 0 disables the throughput calculation and the
         * connection will only time out based on the {@link #httpTimeoutMillis(int)} value.
         * <p>
         * The default is 100 KiB/s.
         * This is only used when communicating over HTTP transport, and it's illegal to call this method when
         * communicating over TCP transport.
         *
         * @param minRequestThroughput minimum expected throughput in bytes per second for HTTP requests.
         * @return this instance for method chaining
         */
        public LineSenderBuilder minRequestThroughput(int minRequestThroughput) {
            if (minRequestThroughput < 1) {
                throw new LineSenderException("minimum request throughput must not be negative ")
                        .put("[minRequestThroughput=").put(minRequestThroughput).put("]");
            }
            this.minRequestThroughput = minRequestThroughput;
            return this;
        }

        /**
         * Set the multicast TTL for UDP transport. Only valid for UDP transport.
         * <br>
         * Valid range: 0-255.
         * <br>
         * Default value: 0 (restricted to same host). Set to 1 for local subnet.
         *
         * @param multicastTtl multicast TTL value
         * @return this instance for method chaining
         */
        public LineSenderBuilder multicastTtl(int multicastTtl) {
            if (this.multicastTtl != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("multicast TTL was already configured ")
                        .put("[multicastTtl=").put(this.multicastTtl).put("]");
            }
            if (multicastTtl < 0) {
                throw new LineSenderException("multicast TTL cannot be negative ")
                        .put("[multicastTtl=").put(multicastTtl).put("]");
            }
            if (multicastTtl > 255) {
                throw new LineSenderException("multicast TTL cannot exceed 255 ")
                        .put("[multicastTtl=").put(multicastTtl).put("]");
            }
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_UDP) {
                throw new LineSenderException("multicast TTL is only supported for UDP transport");
            }
            this.multicastTtl = multicastTtl;
            return this;
        }

        /**
         * Names the owner of the tables and columns this sender auto-creates, the way the {@code OWNED BY}
         * clause of {@code CREATE TABLE} and {@code ALTER TABLE ... ADD COLUMN} does in SQL: the server grants
         * the new tables and columns to this user, group or service account instead of the authenticated
         * principal. The principal may name itself or one of its groups, and the built-in admin any existing
         * entity but an external user. An external user, for example one authenticated with an OpenID Connect
         * token, cannot own anything itself, so it must name one of its groups to have tables or columns
         * auto-created at all.
         * <p>
         * The owner is sent once per connection, in the WebSocket upgrade, and checked there: a server that
         * refuses it rejects the connection, and a server that does not confirm it, one without the feature,
         * fails it. Requires QuestDB Enterprise with access control enabled.
         * <p>
         * This setting is only supported for WebSocket transport.
         *
         * @param owner name of the user, group or service account to own the auto-created tables and columns
         * @return this instance for method chaining
         */
        public LineSenderBuilder ownedBy(String owner) {
            if (this.ownedBy != null) {
                throw new LineSenderException("owned_by was already configured ")
                        .put("[ownedBy=").put(this.ownedBy).put("]");
            }
            if (Chars.isBlank(owner)) {
                throw new LineSenderException("owned_by cannot be empty nor null");
            }
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("owned_by is only supported for WebSocket transport");
            }
            this.ownedBy = owner;
            return this;
        }

        /**
         * Set port where a QuestDB server is listening on.
         *
         * @param port port where a QuestDB server is listening on.
         * @return this instance for method chaining
         */
        public LineSenderBuilder port(int port) {
            if (port < 1 || port > 65535) {
                throw new LineSenderException("invalid port [port=").put(port).put("]");
            }
            this.ports.add(port);
            return this;
        }

        /**
         * Sets the protocol version used by the client to connect to the server.
         * <p>
         * The client currently supports {@link #PROTOCOL_VERSION_V1}, {@link #PROTOCOL_VERSION_V2} and
         * {@link #PROTOCOL_VERSION_V3} (default).
         * <p>
         * In most cases, this method should not be called. Set {@link #PROTOCOL_VERSION_V1} only when connecting to a legacy server.
         * <p>
         *
         * @param protocolVersion The desired protocol version.
         * @return This instance for method chaining.
         */
        public LineSenderBuilder protocolVersion(int protocolVersion) {
            if (this.protocolVersion != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("protocol version was already configured ")
                        .put("[protocolVersion=").put(this.protocolVersion).put("]");
            }
            if (protocolVersion < PROTOCOL_VERSION_V1 || protocolVersion > PROTOCOL_VERSION_V3) {
                throw new LineSenderException("current client only supports protocol version 1(text format for all datatypes), " +
                        "2(binary format for part datatypes), 3(decimal datatype) or explicitly unset");
            }
            this.protocolVersion = protocolVersion;
            return this;
        }

        /**
         * Initial reconnect backoff in millis. Doubled (with jitter) each
         * failed attempt, capped at {@link #reconnectMaxBackoffMillis(long)}.
         * Default {@code 100}. WebSocket only.
         */
        public LineSenderBuilder reconnectInitialBackoffMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("reconnect_initial_backoff_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("reconnect_initial_backoff_millis must be > 0: ").put(millis);
            }
            this.reconnectInitialBackoffMillis = millis;
            return this;
        }

        /**
         * Poison-frame detector threshold: consecutive server rejections
         * (retriable NACK, or non-orderly close after a send) of the SAME
         * head-of-line frame, with no ack progress in between, before the
         * sender declares the frame poisoned and latches a typed terminal
         * instead of reconnect-replaying forever. Retriable rejections below
         * the threshold recycle the connection and replay from the
         * store-and-forward log — no data is dropped either way.
         * Default {@code 4}. WebSocket only.
         */
        public LineSenderBuilder maxFrameRejections(int rejections) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("max_frame_rejections is only supported for WebSocket transport");
            }
            if (rejections < 1) {
                throw new LineSenderException("max_frame_rejections must be >= 1: ").put(rejections);
            }
            this.maxFrameRejections = rejections;
            return this;
        }

        /**
         * Minimum wall-clock dwell (millis) a suspected frame must stay
         * poisoned before the poison detector escalates to a typed terminal,
         * even once {@link #maxFrameRejections(int)} strikes have accrued.
         * With paced recycles, strikes can accrue in well under a second (e.g.
         * a middlebox/LB that accepts the connection then non-orderly-closes
         * each cycle while its backend is briefly down), so a strike count
         * alone can turn a transient outage into a producer-fatal terminal.
         * This window guarantees a brief outage a chance to clear (an OK
         * at/beyond the suspect resets the detector) first. {@code 0} disables
         * the dwell (immediate escalation at the strike threshold).
         * Default {@code 5_000} (5 s). WebSocket only.
         */
        public LineSenderBuilder poisonMinEscalationWindowMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("poison_min_escalation_window_millis is only supported for WebSocket transport");
            }
            if (millis < 0) {
                throw new LineSenderException("poison_min_escalation_window_millis must be >= 0: ").put(millis);
            }
            this.poisonMinEscalationWindowMillis = millis;
            return this;
        }

        /**
         * Max reconnect backoff in millis. Caps the exponential growth so
         * a long outage doesn't end up sleeping minutes between attempts.
         * Default {@code 5_000} (5 s). WebSocket only.
         */
        public LineSenderBuilder reconnectMaxBackoffMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("reconnect_max_backoff_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("reconnect_max_backoff_millis must be > 0: ").put(millis);
            }
            this.reconnectMaxBackoffMillis = millis;
            return this;
        }

        /**
         * Cap on the blocking initial-connect retry budget when
         * {@code initial_connect_retry=sync}. {@code fromConfig} retries
         * with exponential backoff until connect succeeds or this many
         * millis elapse, then throws. The background reconnect loop
         * (mid-stream outages and async initial connect) does NOT consult
         * this value: endpoint and transport failures are retried indefinitely
         * until {@code close()}.
         * <p>
         * Default {@code 300_000} (5 minutes). Lower for fail-fast startup;
         * higher for tolerating a slow server boot. Must be positive: a zero
         * budget would make the SYNC initial connect throw without a single
         * attempt (even against a healthy server) and would collapse the
         * background drainer's durable-ack settle budget to its first sweep.
         * WebSocket only.
         */
        public LineSenderBuilder reconnectMaxDurationMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("reconnect_max_duration_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("reconnect_max_duration_millis must be > 0: ").put(millis);
            }
            this.reconnectMaxDurationMillis = millis;
            return this;
        }

        /**
         * Opts the connection in for STATUS_DURABLE_ACK frames, using the
         * legacy "true" request token. Equivalent to
         * {@code requestDurableAck("on")}: requests the replicated tier, so
         * servers without primary replication deny the request and the
         * sender fails at connect.
         * <p>
         * This setting is only supported for WebSocket transport.
         *
         * @param enabled true to request durable ACKs
         * @return this instance for method chaining
         */
        public LineSenderBuilder requestDurableAck(boolean enabled) {
            return requestDurableAckTiers(enabled
                    ? DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE
                    : DurableAckTiers.NONE);
        }

        /**
         * Requests durable-ack streams by tier set. Accepted values:
         * {@code off}, {@code on} (legacy alias for the replicated tier),
         * {@code local}, {@code replicated}, {@code local,replicated}.
         * <ul>
         *   <li>{@code local} -- the server emits STATUS_LOCAL_DURABLE_ACK
         *       frames once commits are fdatasync-durable on its disk; the
         *       sender trims its store-and-forward copy on them.</li>
         *   <li>{@code replicated} -- the server emits STATUS_DURABLE_ACK
         *       frames once commits reach the object store; the sender trims
         *       on them.</li>
         *   <li>{@code local,replicated} -- both streams; the sender trims on
         *       the replicated ack (the strongest requested guarantee) and
         *       receives local acks as early progress signals.</li>
         * </ul>
         * The server grants the full requested set or denies the request
         * entirely (the sender then fails at connect); it never substitutes
         * a weaker guarantee.
         * <p>
         * This setting is only supported for WebSocket transport.
         *
         * @param tiers the requested tier set
         * @return this instance for method chaining
         */
        public LineSenderBuilder requestDurableAck(CharSequence tiers) {
            int parsed = DurableAckTiers.parseConfigValue(tiers);
            if (parsed < 0) {
                throw new LineSenderException("invalid request_durable_ack [value=").put(tiers).put(", allowed-values=[on, off, local, replicated, local,replicated]]");
            }
            return requestDurableAckTiers(parsed);
        }

        private LineSenderBuilder requestDurableAckTiers(int tiers) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("request_durable_ack is only supported for WebSocket transport");
            }
            this.durableAckTiers = tiers;
            this.durableAckTiersExplicitlySet = true;
            return this;
        }

        /**
         * Enables transactional mode. Auto-flush sends data to the server
         * with {@code FLAG_DEFER_COMMIT}; only an explicit {@code flush()}
         * triggers the server-side WAL commit. This allows accumulating
         * datasets larger than the server's recv buffer while committing
         * atomically per table.
         *
         * @param enabled true to enable transactional mode
         * @return this instance for method chaining
         */
        public LineSenderBuilder transactional(boolean enabled) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("transactional is only supported for WebSocket transport");
            }
            this.transactional = enabled;
            return this;
        }

        /**
         * Configures the maximum time the Sender will spend retrying upon receiving a recoverable error from the server.
         * <br>
         * This setting is applicable only when communicating over the HTTP transport, and it is illegal to invoke this
         * method when communicating over the TCP transport.
         * <p>
         * Recoverable errors are those not caused by the client sending invalid data to the server. For instance,
         * connection issues or server outages are considered recoverable errors, whereas attempts to send a row
         * with an incorrect data type are not.
         * <p>
         * Setting this value to zero disables retries entirely. In such cases, the Sender will throw an exception
         * immediately. It's important to note that the Sender does not retry operations that fail
         * during {@link #close()}. Therefore, it is recommended to explicitly call {@link #flush()} before closing
         * the Sender.
         * <p>
         * <b>Warning:</b> Retrying may lead to data duplication. It is advisable to use
         * <a href="https://questdb.io/docs/concept/deduplication/">QuestDB deduplication</a> to mitigate this risk.
         * <p>
         * Default value: 10,000 milliseconds.
         *
         * @param retryTimeoutMillis the maximum retry duration in milliseconds.
         * @return this instance, enabling method chaining.
         */
        public LineSenderBuilder retryTimeoutMillis(int retryTimeoutMillis) {
            if (this.retryTimeoutMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("retry timeout was already configured ")
                        .put("[retryTimeoutMillis=").put(this.retryTimeoutMillis).put("]");
            }
            if (retryTimeoutMillis < 0) {
                throw new LineSenderException("retry timeout cannot be negative ")
                        .put("[retryTimeoutMillis=").put(retryTimeoutMillis).put("]");
            }
            if (protocol == PROTOCOL_TCP) {
                throw new LineSenderException("retrying is not supported for TCP protocol");
            }
            this.retryTimeoutMillis = retryTimeoutMillis;
            return this;
        }

        /**
         * Names this sender's slot inside the SF group root (see
         * {@link #storeAndForwardDir(String)}). The actual on-disk slot is
         * {@code <sf_dir>/<sender_id>/}, locked exclusively for the sender's
         * lifetime via {@code flock}. Default is {@code "default"}.
         * <p>
         * Multi-sender deployments writing to the same group root MUST set
         * this to a distinct value per sender; the second sender to start
         * with a colliding id fails fast with "sf slot already in use".
         * <p>
         * Allowed characters: letters, digits, {@code _ -}. No path
         * separators, no {@code .}, no spaces — the id is used verbatim as
         * a directory name.
         */
        public LineSenderBuilder senderId(String id) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("sender_id is only supported for WebSocket transport");
            }
            validateSenderId(id);
            this.senderId = id;
            return this;
        }

        /**
         * The slot id ({@code sender_id}) currently configured on this
         * builder, either parsed from the config string or left at its
         * {@code "default"} default. Introspection hook for the connection
         * pool, which derives a distinct per-slot id from this base so that
         * multiple pooled senders sharing one {@code sf_dir} don't collide
         * on the slot {@code flock}.
         */
        public String getConfiguredSenderId() {
            return senderId;
        }

        /**
         * The store-and-forward group root ({@code sf_dir}) currently
         * configured on this builder, or {@code null} when SF is disabled.
         * Introspection hook for the connection pool, which needs the group
         * root to locate its own managed slot dirs {@code <sf_dir>/<base>-<i>}
         * when recovering unacked data a previous run left behind.
         */
        public String getConfiguredSfDir() {
            return sfDir;
        }

        /**
         * The {@code sf_max_total_bytes} cap {@link #build()} applies: the
         * configured value, or the default for the configured backing (128 MiB
         * in memory, 10 GiB with {@code sf_dir}, and never less than two
         * segments). Introspection hook for the connection pool, which sizes
         * the one budget all of its senders share from this value. Returns
         * {@code -1} for transports other than WebSocket, which have no
         * segment ring to cap.
         */
        public long getResolvedSfMaxTotalBytes() {
            return protocol == PROTOCOL_WEBSOCKET ? resolveSfMaxTotalBytes() : -1L;
        }

        /**
         * Excludes the connection pool's <em>live</em> slot set from
         * {@link #drainOrphans(boolean)} scanning: a sibling slot under
         * {@code sf_dir} named {@code <base>-<index>} with
         * {@code 0 <= index < slotCount} is never treated as a drainable orphan.
         * <p>
         * Internal introspection hook for the connection pool. The pool gives
         * each pooled SF sender a distinct slot id {@code <base>-<index>} and
         * recovers each slot's unacked data itself when it (re)creates that
         * slot. Without this exclusion, one pooled sender's startup drainer
         * could adopt a sibling pool slot's lock and dir, reintroducing the
         * very "sf slot already in use" collision the per-slot ids were added
         * to prevent.
         * <p>
         * Unlike a blanket {@code <base>-} prefix exclusion, the bound is the
         * pool's {@code maxSize}: a same-base slot whose index is at or above
         * {@code slotCount} (e.g. {@code <base>-3} left behind by a larger pool
         * before {@code maxSize} shrank from 4 to 2) is NOT excluded and is
         * drained like any foreign leftover, so its unacked data is recovered
         * instead of being silently stranded. Foreign leftovers (a different
         * base, or a bare un-suffixed id) are also still drained.
         * <p>
         * Pass a {@code null}/empty base or {@code slotCount <= 0} to disable
         * the exclusion (the default).
         */
        public LineSenderBuilder orphanDrainExcludeManagedSlots(String base, int slotCount) {
            this.orphanDrainBase = base;
            this.orphanDrainSlotCount = slotCount;
            return this;
        }

        /**
         * True iff store-and-forward is enabled (an {@code sf_dir} was set).
         * Introspection hook for the connection pool: SF senders own an
         * exclusive on-disk slot, so each pooled sender needs its own slot
         * id, whereas non-SF (memory-mode / HTTP / TCP) senders share no
         * such resource and need no per-slot identity.
         */
        public boolean isStoreAndForwardEnabled() {
            return sfDir != null;
        }

        /**
         * Row-encoding contract when a table's schema is not obtainable --
         * see {@link SchemaMode} for the value semantics. Default
         * {@link SchemaMode#AUTO}. WebSocket transport only.
         */
        public LineSenderBuilder schemaMode(SchemaMode mode) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("schema_mode is only supported for WebSocket transport");
            }
            if (mode == null) {
                throw new LineSenderException("schema_mode cannot be null");
            }
            this.schemaMode = mode;
            return this;
        }

        /**
         * How long a cached table schema stays fresh without server confirmation
         * before the next batch re-validates it with {@code DESCRIBE}. Default
         * 1 s; {@code Long.MAX_VALUE} disables age-based re-validation (relying
         * on ACK feedback and rejection re-checks, still rate-limited at 1 s).
         * Acknowledged batches refresh the timestamp; expiry never evicts the
         * cache while offline or backlogged. WebSocket only.
         */
        public LineSenderBuilder schemaTtlMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("schema_ttl_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("schema_ttl_millis must be > 0: ").put(millis);
            }
            this.schemaTtlMillis = millis;
            return this;
        }

        /**
         * Per-lookup wait budget, including negotiation and reconnects.
         * Default 30 s; {@code Long.MAX_VALUE} waits indefinitely.
         * On timeout, {@link SchemaMode#AUTO} uses legacy encoding and
         * {@link SchemaMode#STRICT} fails the row. Later lookups may wait again.
         * WebSocket only.
         */
        public LineSenderBuilder schemaWaitMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("schema_wait_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("schema_wait_millis must be > 0: ").put(millis);
            }
            this.schemaWaitMillis = millis;
            return this;
        }

        /**
         * Per-call deadline for {@code Sender.flush()} spinning on a full
         * cursor segment ring waiting for ACKs to drain space. Default
         * 30 s. Lower for fail-fast services that prefer surfacing
         * backpressure as an error; raise for offline-tolerant pipelines
         * that should ride out long server pauses. Values exceeding
         * {@code Long.MAX_VALUE / 1_000_000L} ms saturate at
         * {@code Long.MAX_VALUE} ns.
         */
        public LineSenderBuilder sfAppendDeadlineMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("sf_append_deadline_millis is only supported for WebSocket transport");
            }
            if (millis <= 0) {
                throw new LineSenderException("sf_append_deadline_millis must be > 0: ").put(millis);
            }
            this.sfAppendDeadlineMillis = millis;
            return this;
        }

        /**
         * Enables store-and-forward and sets its directory. Setting the SF
         * directory <i>is</i> the on-switch — there is no separate
         * enable/disable flag. SF is off iff {@code dir} was never set.
         * <p>
         * The sender publishes each batch into a memory-mapped segment before
         * transmission and reclaims acknowledged segments in the background.
         * The default {@link SfDurability#MEMORY} mode relies on OS page-cache
         * writeback: it survives a producer-process restart but not guaranteed
         * host power loss. {@link SfDurability#PERIODIC} adds checked background
         * storage barriers at the configured target cadence.
         * <p>
         * On restart, the sender replays frames after its durable acknowledgement
         * watermark. An acknowledgement that reached the server but not that
         * watermark can replay, so applications that require row-level
         * idempotence should configure server-side deduplication.
         * WebSocket transport only.
         * <p>
         * When the sender treats a frame rejection as {@link SenderError.Policy#TERMINAL}
         * (such as {@link SenderError.Category#SCHEMA_MISMATCH} after an
         * unsupported {@code ALTER COLUMN TYPE}, or a retriable rejection that
         * hits {@link #maxFrameRejections(int)} across at least
         * {@link #poisonMinEscalationWindowMillis(long)}), the sender halts
         * without discarding queued frames. A restarted sender replays the
         * rejected frame and halts again until you fix the server-side cause
         * (for example, revert the {@code ALTER}) or stop the sender (or
         * {@link QuestDB} pool) and remove its slot directory. The slot
         * directory is {@code <sf_dir>/<sender_id>/} (where
         * {@link #senderId(String)} defaults to {@code default}) for a
         * standalone {@link Sender}, or {@code <sf_dir>/<sender_id>-<index>/}
         * in a {@link QuestDB} pool; removing it discards all unacknowledged
         * frames in that slot.
         * <p>
         * The sender takes ownership of the underlying SF storage and closes
         * it when the sender itself is closed.
         *
         * @param dir filesystem directory; created if it doesn't exist
         */
        public LineSenderBuilder storeAndForwardDir(String dir) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            if (Chars.isBlank(dir)) {
                throw new LineSenderException("store_and_forward dir cannot be empty");
            }
            this.sfDir = dir;
            return this;
        }

        /**
         * Selects the durability contract for SF appends and flushes. See
         * {@link SfDurability} for the value semantics. The client currently
         * supports {@link SfDurability#MEMORY} and
         * {@link SfDurability#PERIODIC}; {@code build()} rejects the reserved
         * {@code FLUSH} and {@code APPEND} values.
         * <p>
         * Replaces the prior pair of independent {@code sf_fsync} and
         * {@code sf_fsync_on_flush} booleans — they were three states
         * crammed into two flags. WebSocket transport only.
         */
        public LineSenderBuilder storeAndForwardDurability(SfDurability durability) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            if (durability == null) {
                throw new LineSenderException("sf_durability cannot be null");
            }
            this.sfDurability = durability;
            return this;
        }

        /**
         * Maximum bytes per segment file before rotation, the builder form of
         * the {@code sf_max_segment_bytes} connect-string key. Smaller segments
         * mean faster trim of acked data; larger segments mean fewer rotations.
         * Default: {@code 4 MiB}. WebSocket transport only.
         *
         * @param maxSegmentBytes per-segment cap in bytes; must be positive
         */
        public LineSenderBuilder storeAndForwardMaxSegmentBytes(long maxSegmentBytes) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            if (maxSegmentBytes <= 0) {
                throw new LineSenderException("sf_max_segment_bytes must be positive: ").put(maxSegmentBytes);
            }
            this.sfMaxSegmentBytes = maxSegmentBytes;
            return this;
        }

        /**
         * Hard cap on cursor-allocated bytes: active + sealed segments, plus
         * with {@code sf_dir} the symbol-dictionary side-file and the segment
         * pre-created for the next rotation (taken only while there is room).
         * When the cap is reached, the producer's {@code Sender.flush()}
         * blocks until ACK-driven trim frees space; if the cap is exhausted
         * past the configured deadline (default 30 s), {@code flush()} throws.
         * Default: {@code 128 MiB} of native memory without {@code sf_dir},
         * {@code 10 GiB} of disk with it. WebSocket transport only.
         * <p>
         * The cap belongs to this sender alone unless it is built with
         * {@link #storeAndForwardSharedBudget(SegmentBudget)}. The connection
         * pool behind {@link QuestDB} does that for every sender it builds,
         * so in a pool the cap bounds all pooled senders together, not each
         * of them.
         */
        public LineSenderBuilder storeAndForwardMaxTotalBytes(long maxTotalBytes) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            if (maxTotalBytes <= 0) {
                throw new LineSenderException("sf_max_total_bytes must be positive: ").put(maxTotalBytes);
            }
            this.sfMaxTotalBytes = maxTotalBytes;
            return this;
        }

        /**
         * Charges this sender's cursor segments to {@code budget}, shared with
         * every other sender built on it, instead of to a private budget of
         * {@code sf_max_total_bytes}. Together those senders never hold more
         * than the budget's capacity, except that each is always granted its
         * minimum working set: the active segment plus the one it rotates
         * into. This
         * sender's own {@code sf_max_total_bytes} then caps only the
         * background orphan drainers it starts. The connection pool behind
         * {@link QuestDB} builds every sender this way. WebSocket transport
         * only.
         *
         * @param budget the shared budget, or {@code null} for a private one
         *               (the default)
         * @return this instance for method chaining
         */
        public LineSenderBuilder storeAndForwardSharedBudget(SegmentBudget budget) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            this.sfSharedBudget = budget;
            return this;
        }

        /**
         * Sets the target background checkpoint cadence for
         * {@link SfDurability#PERIODIC}. Scheduler and storage latency add to
         * the configured interval. Defaults to 5000 ms in periodic mode.
         */
        public LineSenderBuilder storeAndForwardSyncIntervalMillis(long millis) {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("store_and_forward is only supported for WebSocket transport");
            }
            if (millis <= 0L || millis > Long.MAX_VALUE / 1_000_000L) {
                throw new LineSenderException("sf_sync_interval_millis is out of range: ").put(millis);
            }
            this.sfSyncIntervalMillis = millis;
            return this;
        }

        private static boolean charsEqualsRange(CharSequence a, CharSequence b, int bStart, int bEnd) {
            int len = bEnd - bStart;
            if (a.length() != len) {
                return false;
            }
            for (int i = 0; i < len; i++) {
                if (a.charAt(i) != b.charAt(bStart + i)) {
                    return false;
                }
            }
            return true;
        }

        private static void checkSeparated(String option, CharSequence value) {
            try {
                ConfigErrorText.checkSeparated(option, value);
            } catch (IllegalArgumentException e) {
                throw new LineSenderException(e.getMessage());
            }
        }

        private static int getValue(CharSequence configurationString, int pos, StringSink sink, String name) {
            if ((pos = ConfStringParser.value(configurationString, pos, sink)) < 0) {
                throw new LineSenderException("invalid ").put(name).put(" [error=").put(sink).put("]");
            }
            return pos;
        }

        // Every cursor engine build() creates -- including the fresh slot that
        // replaces a quarantined one -- charges the shared budget when the sender
        // was given one, and a private budget of sfMaxTotalBytes otherwise.
        private static CursorSendEngine newCursorEngine(
                String slotPath,
                long sfMaxSegmentBytes,
                long sfMaxTotalBytes,
                SegmentBudget sfSharedBudget,
                long sfAppendDeadlineNanos,
                long sfSyncIntervalNanos
        ) {
            if (sfSharedBudget != null) {
                return new CursorSendEngine(slotPath, sfMaxSegmentBytes, sfSharedBudget,
                        sfAppendDeadlineNanos, sfSyncIntervalNanos);
            }
            return new CursorSendEngine(slotPath, sfMaxSegmentBytes, sfMaxTotalBytes,
                    sfAppendDeadlineNanos, sfSyncIntervalNanos);
        }

        private static SfDurability parseDurabilityValue(@NotNull StringSink value) {
            if (Chars.equalsIgnoreCase("memory", value)) return SfDurability.MEMORY;
            if (Chars.equalsIgnoreCase("periodic", value)) return SfDurability.PERIODIC;
            if (Chars.equalsIgnoreCase("flush", value)) return SfDurability.FLUSH;
            if (Chars.equalsIgnoreCase("append", value)) return SfDurability.APPEND;
            throw new LineSenderException("invalid sf_durability [value=").put(ConfigErrorText.value(value))
                    .put(", allowed-values=[memory, periodic, flush, append]]");
        }

        private static int parseIntValue(@NotNull StringSink value, @NotNull String name) {
            if (Chars.isBlank(value)) {
                throw new LineSenderException(name).put(" cannot be empty");
            }
            try {
                return Numbers.parseInt(value);
            } catch (NumericException e) {
                throw new LineSenderException("invalid ").put(name).put(" [value=").put(ConfigErrorText.value(value)).put("]");
            }
        }

        private static long parseLongValue(@NotNull StringSink value, @NotNull String name) {
            if (Chars.isBlank(value)) {
                throw new LineSenderException(name).put(" cannot be empty");
            }
            try {
                return Numbers.parseLong(value);
            } catch (NumericException e) {
                throw new LineSenderException("invalid ").put(name).put(" [value=").put(ConfigErrorText.value(value)).put("]");
            }
        }

        private static int parseSizeIntValue(@NotNull StringSink value, @NotNull String name) {
            long size = parseSizeValue(value, name);
            if (size > Integer.MAX_VALUE) {
                throw new LineSenderException(name).put(" exceeds maximum [value=").put(value).put(']');
            }
            return (int) size;
        }

        /**
         * Parses a byte-count value with optional unit suffix:
         * <ul>
         *   <li>plain decimal: {@code 67108864}</li>
         *   <li>kibibyte: {@code 64k} or {@code 64kb}</li>
         *   <li>mebibyte: {@code 64m} or {@code 64mb}</li>
         *   <li>gibibyte: {@code 4g} or {@code 4gb}</li>
         * </ul>
         * Suffixes are case-insensitive. Powers of 2 (1024-based), not 1000;
         * matches what most JVM size flags accept (-Xmx, -Xss, etc.).
         */
        private static long parseSizeValue(@NotNull StringSink value, @NotNull String name) {
            if (Chars.isBlank(value)) {
                throw new LineSenderException(name).put(" cannot be empty");
            }
            int len = value.length();
            // Strip a trailing 'b' / 'B' so '64m' and '64mb' both work.
            int end = len;
            if (end > 0) {
                char tail = value.charAt(end - 1);
                if (tail == 'b' || tail == 'B') {
                    end--;
                }
            }
            long multiplier = 1L;
            if (end > 0) {
                char unit = value.charAt(end - 1);
                switch (unit) {
                    case 'k':
                    case 'K':
                        multiplier = 1024L;
                        end--;
                        break;
                    case 'm':
                    case 'M':
                        multiplier = 1024L * 1024;
                        end--;
                        break;
                    case 'g':
                    case 'G':
                        multiplier = 1024L * 1024 * 1024;
                        end--;
                        break;
                    case 't':
                    case 'T':
                        multiplier = 1024L * 1024 * 1024 * 1024;
                        end--;
                        break;
                    default: // no unit suffix — treat as raw bytes
                }
            }
            if (end <= 0) {
                throw new LineSenderException("invalid ").put(name).put(" [value=").put(value).put("]");
            }
            // parseLong only takes a full CharSequence. The suffix-trimming
            // path is parser-time (called once per connect string), so a
            // tiny per-call substring allocation is acceptable.
            CharSequence digits = end == len ? value : value.toString().substring(0, end);
            try {
                long n = Numbers.parseLong(digits);
                // Overflow check on multiply (both positive and negative).
                if (multiplier != 1 && (n > Long.MAX_VALUE / multiplier || n < Long.MIN_VALUE / multiplier)) {
                    throw new LineSenderException(name).put(" overflows long [value=").put(value).put(']');
                }
                return n * multiplier;
            } catch (NumericException e) {
                throw new LineSenderException("invalid ").put(name).put(" [value=").put(ConfigErrorText.value(value)).put("]");
            }
        }

        /**
         * Result of {@link #constructEngineOnSlotLocked}: the constructed engine, plus
         * whether construction itself had to quarantine a torn slot to produce it.
         * {@link #build} folds {@code quarantined} into its own connect-loop retry
         * guard, so a construction-time quarantine still counts toward the one
         * quarantine build() allows per attempt -- the invariant a single shared
         * {@code quarantined} local enforced before this method existed.
         */
        static final class ConstructedEngine {
            final CursorSendEngine engine;
            final boolean quarantined;

            ConstructedEngine(CursorSendEngine engine, boolean quarantined) {
                this.engine = engine;
                this.quarantined = quarantined;
            }
        }

        /**
         * Constructs a {@code CursorSendEngine} on {@code slotPath}, quarantining a torn
         * slot exactly as {@link #build}'s connect loop does when the constructor itself
         * hits a terminal recovery verdict. Assumes the caller already holds
         * {@code slotPath}'s logical lock (or {@code slotPath == null}, memory mode):
         * {@link #build} holds it across construction and connect, and the
         * symbol-dictionary recycle holds it across its whole swap.
         */
        static ConstructedEngine constructEngineOnSlotLocked(
                String sfDir, String senderId, String slotPath,
                long maxSegmentBytes, long maxTotalBytes, SegmentBudget sfSharedBudget,
                long appendDeadlineNanos, long syncIntervalNanos,
                SenderErrorHandler errorHandler) {
            // The constructor's own recovery seed can also fail terminally, and
            // not only as UnreplayableSlotException: when SegmentRing.openExisting
            // had to skip an unreadable segment it throws SfRecoveryException (it
            // constructs UnreplayableSlotException nowhere), and where it cannot
            // even prove the chain's identity -- no manifest -- it quarantines the
            // corrupt files and returns an EMPTY recovery rather than refusing.
            // Either way the frame range cannot be shown already-acked, so recovery
            // sets the slot aside rather than risk seeding the ack cursor past
            // frames that were never delivered. All three types below are load
            // bearing; narrowing this catch to UnreplayableSlotException would
            // restore the permanent build() brick for the segment-skip case. That verdict gets
            // the same quarantine-and-continue treatment as build()'s connect()-time
            // verdict; for build() the construction runs outside its retry loop, and
            // for a recycle rebuild there is no loop at all.
            // quarantineTornSlot(null, ...) renames the WHOLE slot directory aside
            // (not just the unreadable segment file) before building the replacement
            // at the original slotPath, so the replacement starts on a genuinely empty
            // directory with nothing left to skip -- it cannot throw the same way
            // twice, which is what makes looping unnecessary here.
            boolean quarantined = false;
            CursorSendEngine cursorEngine;
            try {
                try {
                    cursorEngine = newCursorEngine(
                            slotPath, maxSegmentBytes,
                            maxTotalBytes, sfSharedBudget, appendDeadlineNanos,
                            syncIntervalNanos);
                } catch (SfSanitizedResidueException first) {
                    // NOT terminal, and it must be intercepted ahead of its
                    // SfRecoveryException parent below. Recovery durably zeroed
                    // proven-dead sealed residue BEFORE failing closed, so the
                    // chain on disk is already healed: quarantining here would
                    // set aside a slot whose backlog replays perfectly. Retry
                    // once over the healed chain; a repeat is genuine and takes
                    // the terminal arm.
                    LOG.info("sf slot {}: sealed residue sanitized during recovery ({}); "
                                    + "retrying over the healed chain",
                            slotPath, first.getMessage());
                    cursorEngine = newCursorEngine(
                            slotPath, maxSegmentBytes,
                            maxTotalBytes, sfSharedBudget, appendDeadlineNanos,
                            syncIntervalNanos);
                }
            } catch (UnreplayableSlotException | SfRecoveryException
                     | MmapSegmentCorruptionException e) {
                // The terminal recovery verdicts, and the only ones build()
                // sets a slot aside for. UnreplayableSlotException says the
                // symbol dictionary cannot be rebuilt from any source;
                // SfRecoveryException and MmapSegmentCorruptionException say
                // the durable chain itself is proven corrupt or incomplete.
                // None of the three clears on a retry, and senderId is stable
                // with a not-fully-drained slot retained on close -- so
                // without this arm every restart re-recovers the same slot and
                // throws again, and the application cannot construct a Sender
                // at all, not even to BUFFER new rows.
                //
                // Deliberately NOT catching plain MmapSegmentException or
                // SfOperationalException: those are operational (EMFILE,
                // ENOMEM, an unreadable-but-possibly-intact file). Aborting
                // startup on them is correct; quarantining on them would
                // convert a transient into the permanent loss of a healthy
                // slot's durable frames.
                if (slotPath == null) {
                    throw e;
                }
                quarantined = true;
                cursorEngine = quarantineTornSlot(
                        null, e, sfDir, senderId, slotPath, maxSegmentBytes,
                        maxTotalBytes, sfSharedBudget, appendDeadlineNanos,
                        syncIntervalNanos, errorHandler);
            }
            return new ConstructedEngine(cursorEngine, quarantined);
        }

        /**
         * Sets a slot aside that either connect() (a symbol dictionary that cannot cover its
         * surviving frames, {@code UnreplayableSlotException}) or the
         * {@code CursorSendEngine} constructor itself (a corrupt or incomplete durable
         * chain, {@code SfRecoveryException} / {@code MmapSegmentCorruptionException})
         * declared terminal, and returns a fresh engine on an empty slot so the producer
         * can keep producing.
         * <p>
         * {@code torn} is the live engine to release, or {@code null} when the verdict came
         * from the constructor and no engine was ever built -- there is nothing to
         * {@link CursorSendEngine#close(boolean)} in that case, only the directory to rename.
         * <p>
         * Such a slot is unreplayable BY THIS PRODUCER: either its frames reference symbol ids
         * the recovered dictionary lost (a host/power crash tore the unsynced side-file), so a
         * producer seeded from the short dictionary would hand those ids to different symbols
         * and silently misattribute values -- or recovery could not show a skipped segment's
         * frames were already acked, so replaying would risk seeding the ack cursor past data
         * that was never delivered. Detecting either is correct and load-bearing -- but simply
         * THROWING is not a safe response. {@code senderId} defaults to a stable name, so a
         * restarted process re-adopts the same slot; the engine's close retains a slot that is
         * not fully drained; and so every subsequent {@code build()} would re-recover the same
         * slot and throw again -- forever, until an operator deleted the directory by hand. The
         * application could not construct a Sender at all, and so could not even BUFFER new
         * rows. That trades a bounded, already-lost batch for an unbounded outage of everything
         * after it, which inverts the one guarantee store-and-forward exists to give.
         * <p>
         * So: rename the slot aside instead, and mark it {@code .failed}. The verdict is
         * authoritative -- the recovery seed already tried every source of truth (the
         * persisted prefix AND the surviving frames' own deltas, or the per-segment scan for
         * a skipped segment), and the orphan drainer's own replay guard uses that same walk, so there
         * is nothing a drainer could rebuild that the seed did not. {@code markFailed} (below)
         * therefore quarantines the copy for a human rather than leaving a drainer to retry an
         * unreplayable slot forever; a full-dictionary-fallback slot never reaches here, because
         * its dictionary is discarded at recovery and it never throws. The bytes are preserved
         * on disk for forensics and a manual resend, and the new name -- NOT the sender's own
         * slot name -- keeps a restarted sender from re-adopting it (and, for the segment-skip case, also
         * keeps a later recovery from ever re-scanning the individually-renamed {@code .corrupt}
         * segment inside it). The producer, meanwhile, starts on a clean empty slot and never
         * notices.
         * <p>
         * If the rename fails (a Windows share lock, a read-only mount) there is no way to
         * free the slot name without destroying data, so fall back to the old behaviour and
         * throw -- loudly, and never silently dropping bytes.
         */
        private static CursorSendEngine quarantineTornSlot(
                CursorSendEngine torn, RuntimeException cause, String sfDir,
                String senderId, String slotPath,
                long sfMaxSegmentBytes, long sfMaxTotalBytes, SegmentBudget sfSharedBudget,
                long sfAppendDeadlineNanos, long sfSyncIntervalNanos,
                io.questdb.client.SenderErrorHandler errorHandler
        ) {
            // The verdict, and the reason, come from the recovery seed -- the only code that
            // has tried every source of truth. Recomputing them here would mean a second,
            // independently-drifting notion of "unreplayable".
            final String detail = cause.getMessage();
            // Release the slot lock and the dictionary fd before renaming. connect()'s failure
            // path already closed the engine; close() is idempotent, so make it explicit rather
            // than depend on that. close(false): build() holds the logical slot lock across this
            // whole transition -- that is precisely what serialises the rename against a queued
            // orphan drainer -- so the engine must not unlink it. torn is null when the verdict
            // came from the constructor itself: no engine was ever built, so there is nothing to
            // close.
            if (torn != null) {
                try {
                    torn.close(false);
                } catch (Throwable ignored) {
                    // Best-effort, like build()'s other rollback closes. A failed close
                    // here (fsync of a not-fully-drained slot, a torn dictionary fd)
                    // must not abort the quarantine: skipping the rename and markFailed
                    // below would restore the permanent build() brick this method
                    // exists to remove, and replace the recovery verdict in `cause`
                    // with a secondary close failure.
                }
            }
            Runnable hook = quarantineAfterCloseHook;
            if (hook != null) {
                hook.run();
            }

            FilesFacade ff = quarantineFilesFacade;
            String quarantinePath = null;
            for (int i = 0; i < MAX_QUARANTINE_SLOT_ATTEMPTS; i++) {
                String candidate = sfDir + "/" + senderId + QUARANTINE_SLOT_SUFFIX + i;
                if (!ff.exists(candidate)) {
                    quarantinePath = candidate;
                    break;
                }
            }
            if (quarantinePath == null || ff.rename(slotPath, quarantinePath) != 0) {
                throw new LineSenderException(
                        detail + "; the affected data must be resent. The slot could not be set aside "
                                + "automatically (" + (quarantinePath == null
                                ? "too many quarantined slots already under " + sfDir
                                : "rename to " + quarantinePath + " failed")
                                + "), so this sender cannot start until "
                                + slotPath + " is moved or removed by hand");
            }
            // Mark the quarantined copy so the orphan drainer treats it as a
            // human-in-the-loop slot rather than silently retrying it forever.
            OrphanScanner.markFailed(quarantinePath, detail);
            LOG.error("{} -- the slot has been set aside at {} and the affected data must be resent; "
                            + "this sender continues on a fresh, empty slot at {}",
                    detail, quarantinePath, slotPath);
            // build() no longer throws for this -- it starts the producer on a fresh slot so
            // the outage stays bounded. But abandoning buffered rows is precisely the event a
            // caller must be able to act on, and LOG.error alone cannot carry it: this client
            // ships slf4j-api with no binding, so an embedding app with no provider gets a NOP
            // logger and the loss is announced nowhere. Deliver it programmatically too, so an
            // errorHandler can alert / page / record it. Dispatched synchronously here: at
            // build time the async SenderErrorDispatcher does not exist yet, and at a recycle
            // rebuild a data-loss notice must not be dropped under its inbox pressure. A
            // throwing handler must not turn a contained outage back into a failed build, so
            // swallow anything it raises.
            if (errorHandler != null) {
                try {
                    errorHandler.onError(SenderError.dataLoss(
                            detail + " [slot set aside at " + quarantinePath
                                    + "; sender continues on a fresh slot at " + slotPath + ']',
                            quarantinePath));
                } catch (Throwable handlerFailure) {
                    LOG.error("sender error handler threw while reporting a quarantined slot: {}",
                            String.valueOf(handlerFailure));
                }
            }
            return newCursorEngine(slotPath, sfMaxSegmentBytes, sfMaxTotalBytes, sfSharedBudget,
                    sfAppendDeadlineNanos, sfSyncIntervalNanos);
        }

        @TestOnly
        public static void setQuarantineAfterCloseHookForTest(Runnable hook) {
            quarantineAfterCloseHook = hook;
        }

        @TestOnly
        public static void setQuarantineFilesFacadeForTest(FilesFacade ff) {
            quarantineFilesFacade = ff == null ? FilesFacade.INSTANCE : ff;
        }

        private static int resolveIPv4(String host) {
            try {
                byte[] addr = InetAddress.getByName(host).getAddress();
                if (addr.length != 4) {
                    throw new LineSenderException("IPv6 addresses are not supported [host=").put(host).put("]");
                }
                return ((addr[0] & 0xFF) << 24)
                        | ((addr[1] & 0xFF) << 16)
                        | ((addr[2] & 0xFF) << 8)
                        | (addr[3] & 0xFF);
            } catch (UnknownHostException e) {
                throw new LineSenderException("could not resolve host [host=" + host + "]", e);
            }
        }

        private static RuntimeException rethrow(Throwable t) {
            if (t instanceof LineSenderException) {
                throw (LineSenderException) t;
            }
            throw new LineSenderException(t);
        }

        private static void validateSenderId(String id) {
            if (id == null || id.isEmpty()) {
                throw new LineSenderException("sender_id must not be empty");
            }
            for (int i = 0, n = id.length(); i < n; i++) {
                char c = id.charAt(i);
                boolean ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9') || c == '_' || c == '-';
                if (!ok) {
                    throw new LineSenderException(
                            "sender_id contains invalid character: '" + c
                                    + "' (allowed: letters, digits, _ -)");
                }
            }
        }

        private void addAddressEntry(CharSequence src, int start, int end, int defaultPort) {
            int entryNumber = hosts.size() + 1;
            int colon = Chars.indexOf(src, start, end, ':');
            if (colon == end - 1) {
                throw new LineSenderException("invalid address, use IPv4 address or a domain name [address=")
                        .put(ConfigErrorText.address(src.subSequence(start, end), entryNumber)).put("]");
            }
            int hostEnd = colon < 0 ? end : colon;
            int portStart = colon < 0 ? end : colon + 1;
            while (hostEnd > start && Character.isWhitespace(src.charAt(hostEnd - 1))) hostEnd--;
            while (portStart < end && Character.isWhitespace(src.charAt(portStart))) portStart++;
            int parsedPort = -1;
            if (colon >= 0) {
                try {
                    parsedPort = Numbers.parseInt(src, portStart, end);
                    if (parsedPort < 1 || parsedPort > 65535) {
                        throw new LineSenderException("invalid port [port=").put(parsedPort).put("]");
                    }
                } catch (NumericException e) {
                    throw new LineSenderException("cannot parse a port from the address, use IPv4 address or a domain name")
                            .put(" [address=").put(ConfigErrorText.address(src.subSequence(start, end), entryNumber)).put("]");
                }
            }
            if (hostEnd == start) {
                throw new LineSenderException("empty host in addr entry [address=")
                        .put(src.subSequence(start, end)).put("]");
            }
            int effectivePort = parsedPort != -1 ? parsedPort : defaultPort;
            for (int i = 0, n = hosts.size(); i < n; i++) {
                String storedHost = hosts.get(i);
                if (charsEqualsRange(storedHost, src, start, hostEnd)) {
                    int storedEffectivePort = ports.size() > i && ports.getQuick(i) != PORT_NOT_SET
                            ? ports.getQuick(i) : defaultPort;
                    if (storedEffectivePort == effectivePort) {
                        throw new LineSenderException("duplicated addresses are not allowed [address=")
                                .put(ConfigErrorText.address(src.subSequence(start, end), entryNumber)).put("]");
                    }
                }
            }
            while (ports.size() < hosts.size()) {
                ports.add(defaultPort);
            }
            hosts.add(src.subSequence(start, hostEnd).toString());
            ports.add(effectivePort);
        }

        private void appendAddress(String host, int port) {
            hosts.add(host);
            ports.add(port);
        }

        private QwpWebSocketSender buildWebSocket(HttpTokenProvider tokenProvider) {
            final boolean managedMode = managedDiscoveryClient != null || managedDiscoveryConnectConfig != null;
            if (!managedMode && hosts.size() < 1) {
                throw new LineSenderException("WebSocket transport requires at least one host:port pair");
            }
            if (tokenProvider != null && !tlsEnabled && CLEARTEXT_PROVIDER_WARNED.compareAndSet(false, true)) {
                // design/qwp-token-provider-spec.md, section 9: a configured token_provider is rejected on ws::,
                // but an application-supplied provider is the application's call - warn once instead.
                LOG.warn("a token provider is used over ws:: (no TLS): bearer tokens cross the network in "
                        + "cleartext; use wss:: in production");
            }

            int actualAutoFlushRows = autoFlushRows == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_WS_AUTO_FLUSH_ROWS : autoFlushRows;
            int actualAutoFlushBytes = autoFlushBytes == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_WS_AUTO_FLUSH_BYTES : autoFlushBytes;
            long actualAutoFlushIntervalNanos;
            if (autoFlushIntervalMillis == PARAMETER_NOT_SET_EXPLICITLY) {
                actualAutoFlushIntervalNanos = DEFAULT_WS_AUTO_FLUSH_INTERVAL_NANOS;
            } else if (autoFlushIntervalMillis == Integer.MAX_VALUE) {
                actualAutoFlushIntervalNanos = 0; // explicit off: QwpWebSocketSender treats 0 as disabled
            } else {
                actualAutoFlushIntervalNanos = TimeUnit.MILLISECONDS.toNanos(autoFlushIntervalMillis);
            }

            Supplier<String> wsAuthHeader = buildWebSocketAuthHeader(tokenProvider);

            ClientTlsConfiguration wsTlsConfig = null;
            if (tlsEnabled) {
                String effectiveTrustStorePath = trustStorePath != null
                        ? trustStorePath
                        : (managedDiscoveryConnectConfig != null ? managedDiscoveryConnectConfig.effectiveQwpTlsRoots() : null);
                assert trustStorePassword == null || effectiveTrustStorePath != null;
                wsTlsConfig = new ClientTlsConfiguration(
                        effectiveTrustStorePath,
                        trustStorePassword,
                        tlsValidationMode == TlsValidationMode.DEFAULT
                                ? ClientTlsConfiguration.TLS_VALIDATION_MODE_FULL
                                : ClientTlsConfiguration.TLS_VALIDATION_MODE_NONE
                );
            }

            // Reads the PEM files and validates the pins, so it can fail. Load it before
            // sf_dir, the slot lock or the engine exist: a failure then leaves nothing to release.
            final CoordinatorDiscoveryConfig managedDiscoveryConfig = managedDiscoveryConnectConfig == null
                    ? null
                    : CoordinatorDiscoveryConfig.fromConnectString(
                    managedDiscoveryConnectConfig,
                    managedStorageNamespace,
                    managedDatabaseId
            );

            // Setting sfDir enables store-and-forward (mmap'd, recoverable
            // across sender restarts); omitting it gives memory-only mode
            // (same lock-free architecture, no disk involvement).
            // Durability-combination validation lives in validateParameters
            // so build() and no-connect validation apply the same rules.
            long actualSfMaxSegmentBytes = resolveSfMaxSegmentBytes();
            long actualSfMaxTotalBytes = resolveSfMaxTotalBytes();
            long actualCloseFlushTimeoutMillis = closeFlushTimeoutMillis == CLOSE_FLUSH_TIMEOUT_NOT_SET
                    ? DEFAULT_CLOSE_FLUSH_TIMEOUT_MILLIS
                    : closeFlushTimeoutMillis;
            long actualReconnectMaxDurationMillis =
                    reconnectMaxDurationMillis == PARAMETER_NOT_SET_EXPLICITLY
                            ? CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_DURATION_MILLIS
                            : reconnectMaxDurationMillis;
            long actualReconnectInitialBackoffMillis =
                    reconnectInitialBackoffMillis == PARAMETER_NOT_SET_EXPLICITLY
                            ? CursorWebSocketSendLoop.DEFAULT_RECONNECT_INITIAL_BACKOFF_MILLIS
                            : reconnectInitialBackoffMillis;
            long actualReconnectMaxBackoffMillis =
                    reconnectMaxBackoffMillis == PARAMETER_NOT_SET_EXPLICITLY
                            ? CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_BACKOFF_MILLIS
                            : reconnectMaxBackoffMillis;
            // Resolve the initial-connect mode. An explicit user choice
            // (via initialConnectMode/initialConnectRetry, or the
            // initial_connect_retry conf key) wins unconditionally --
            // including initial_connect_retry=off paired with a tuned
            // reconnect budget. When the user left it unset and tuned
            // any reconnect_* knob, promote to SYNC so the budget they
            // wrote actually applies to the first connect: the knob
            // name reads as a generic retry budget but the underlying
            // path only governs reconnects from an established
            // connection, and silently ignoring the budget on the
            // initial connect is the canonical footgun this implicit
            // upgrade removes.
            InitialConnectMode actualInitialConnectMode;
            if (initialConnectMode != null) {
                actualInitialConnectMode = initialConnectMode;
            } else if (reconnectMaxDurationMillis != PARAMETER_NOT_SET_EXPLICITLY
                    || reconnectInitialBackoffMillis != PARAMETER_NOT_SET_EXPLICITLY
                    || reconnectMaxBackoffMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                actualInitialConnectMode = InitialConnectMode.SYNC;
            } else {
                actualInitialConnectMode = InitialConnectMode.OFF;
            }
            SchemaMode actualSchemaMode = schemaMode == null ? SchemaMode.AUTO : schemaMode;
            long actualSchemaTtlMillis = schemaTtlMillis == PARAMETER_NOT_SET_EXPLICITLY
                    ? QwpWebSocketSender.DEFAULT_SCHEMA_TTL_MILLIS
                    : schemaTtlMillis;
            long actualSchemaWaitMillis = schemaWaitMillis == PARAMETER_NOT_SET_EXPLICITLY
                    ? QwpWebSocketSender.DEFAULT_SCHEMA_WAIT_MILLIS
                    : schemaWaitMillis;
            long actualDurableAckKeepaliveIntervalMillis =
                    durableAckKeepaliveIntervalMillis == DURABLE_ACK_KEEPALIVE_NOT_SET
                            ? CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS
                            : durableAckKeepaliveIntervalMillis;
            int actualMaxFrameRejections = maxFrameRejections != PARAMETER_NOT_SET_EXPLICITLY
                    ? maxFrameRejections
                    : CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS;
            long actualPoisonMinEscalationWindowMillis = poisonMinEscalationWindowMillis != PARAMETER_NOT_SET_EXPLICITLY
                    ? poisonMinEscalationWindowMillis
                    : CursorWebSocketSendLoop.DEFAULT_POISON_MIN_ESCALATION_WINDOW_MILLIS;
            long actualCatchUpCapGapMinEscalationWindowMillis =
                    catchUpCapGapMinEscalationWindowMillis != PARAMETER_NOT_SET_EXPLICITLY
                            ? catchUpCapGapMinEscalationWindowMillis
                            : CursorWebSocketSendLoop.DEFAULT_CATCHUP_CAP_GAP_MIN_ESCALATION_WINDOW_MILLIS;
            int actualSymbolDictResetThreshold = symbolDictResetThreshold != PARAMETER_NOT_SET_EXPLICITLY
                    ? symbolDictResetThreshold
                    : QwpWebSocketSender.DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS;
            long actualSymbolDictResetMaxWaitMillis = symbolDictResetMaxWaitMillis != PARAMETER_NOT_SET_EXPLICITLY
                    ? symbolDictResetMaxWaitMillis
                    : QwpWebSocketSender.DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS;

            // sfDir is the parent (group root); the actual slot lives
            // under sfDir/senderId. This is what the engine sees — the
            // slot lock and segment files all live one level deeper than
            // the user-supplied path. Memory mode skips this composition
            // (slotPath stays null).
            //
            // The slot ctor inside CursorSendEngine creates the slot
            // directory itself, but Files.mkdir is non-recursive — so we
            // must ensure the parent group root exists first.
            String slotPath;
            if (sfDir == null) {
                slotPath = null;
            } else {
                if (!Files.exists(sfDir)) {
                    int rc = Files.mkdir(sfDir, Files.DIR_MODE_DEFAULT);
                    // mkdir is non-zero on failure, but "already exists"
                    // is one such failure. Multiple SF senders sharing one
                    // sf_dir can be built concurrently (the pool calls
                    // build() outside its lock), so two threads can both
                    // pass the exists() check and race into mkdir; the
                    // loser gets EEXIST. Treat a benign creation race --
                    // the dir now exists -- as success and only fail when
                    // the directory is genuinely absent afterwards.
                    if (rc != 0 && !Files.exists(sfDir)) {
                        throw new LineSenderException(
                                "could not create sf_dir: " + sfDir + " rc=" + rc);
                    }
                }
                if (sfDurability == SfDurability.PERIODIC
                        && Files.fsyncParentDir(sfDir) != 0) {
                    throw new LineSenderException(
                            "could not sync parent directory for sf_dir: " + sfDir);
                }
                slotPath = sfDir + "/" + senderId;
            }
            long actualSfAppendDeadlineNanos =
                    sfAppendDeadlineMillis == PARAMETER_NOT_SET_EXPLICITLY
                            ? CursorSendEngine.DEFAULT_APPEND_DEADLINE_NANOS
                            : TimeUnit.MILLISECONDS.toNanos(sfAppendDeadlineMillis);
            long actualSfSyncIntervalNanos = sfDurability == SfDurability.PERIODIC
                    ? (sfSyncIntervalMillis == PARAMETER_NOT_SET_EXPLICITLY
                    ? DEFAULT_SF_SYNC_INTERVAL_MILLIS : sfSyncIntervalMillis) * 1_000_000L
                    : 0L;
            QwpWebSocketSender connected = null;
            // The parent-anchored logical lock is stable across a slot rename. Keep it
            // from before the directory-local lock is acquired until connect() has either
            // adopted that engine or quarantine has closed, renamed and recreated it.
            // This closes the inode-swap window in which an already-queued orphan drainer
            // could otherwise acquire the renamed directory's old .lock and later operate
            // on the fresh slot through the original pathname.
            try (SlotLock logicalSlotLock = slotPath == null
                    ? null
                    : SlotLock.acquireLogical(slotPath)) {
                // Recovery-verdict handling lives in constructEngineOnSlotLocked.
                ConstructedEngine constructed = constructEngineOnSlotLocked(
                        sfDir, senderId, slotPath,
                        actualSfMaxSegmentBytes, actualSfMaxTotalBytes, sfSharedBudget,
                        actualSfAppendDeadlineNanos, actualSfSyncIntervalNanos,
                        errorHandler);
                // Seeded from constructEngineOnSlotLocked's own verdict, not
                // hardcoded false: if construction already quarantined this
                // slot, the connect loop below must count that as the one
                // quarantine build() allows per attempt (see its "quarantined
                // || slotPath == null" guard) rather than starting blind and
                // risking a second quarantineTornSlot pass on what should be
                // an immediate close-and-rethrow.
                boolean quarantined = constructed.quarantined;
                CursorSendEngine cursorEngine = constructed.engine;
                int actualErrorInboxCapacity = errorInboxCapacity != PARAMETER_NOT_SET_EXPLICITLY
                        ? errorInboxCapacity
                        : io.questdb.client.cutlass.qwp.client.sf.cursor.SenderErrorDispatcher.DEFAULT_CAPACITY;
                int actualConnectionListenerInboxCapacity = connectionListenerInboxCapacity != PARAMETER_NOT_SET_EXPLICITLY
                        ? connectionListenerInboxCapacity
                        : io.questdb.client.cutlass.qwp.client.sf.cursor.SenderConnectionDispatcher.DEFAULT_CAPACITY;
                List<QwpWebSocketSender.Endpoint> wsEndpoints =
                        new ArrayList<>(hosts.size());
                for (int i = 0, n = hosts.size(); i < n; i++) {
                    wsEndpoints.add(new QwpWebSocketSender.Endpoint(hosts.getQuick(i), ports.getQuick(i)));
                }
                // The recovery seed inside connect() is the authority on whether a recovered
                // slot can be replayed: it rebuilds the dictionary from its intact prefix and
                // then from the surviving frames' own delta sections, and throws
                // UnreplayableSlotException only once neither source holds the missing ids.
                // Quarantining on anything weaker would set aside slots that recovery can
                // still rescue, so build() waits for that verdict rather than pre-judging it.
                while (connected == null) {
                    try {
                        connected = QwpWebSocketSender.connectWithCredentialSupplier(
                                wsEndpoints,
                                wsTlsConfig,
                                actualAutoFlushRows,
                                actualAutoFlushBytes,
                                actualAutoFlushIntervalNanos,
                                wsAuthHeader,
                                durableAckTiers,
                                cursorEngine,
                                actualCloseFlushTimeoutMillis,
                                actualReconnectMaxDurationMillis,
                                actualReconnectInitialBackoffMillis,
                                actualReconnectMaxBackoffMillis,
                                actualInitialConnectMode,
                                errorHandler,
                                actualErrorInboxCapacity,
                                actualDurableAckKeepaliveIntervalMillis,
                                authTimeoutMillis,
                                connectTimeoutMillis == PARAMETER_NOT_SET_EXPLICITLY ? 0 : connectTimeoutMillis,
                                connectionListener,
                                actualConnectionListenerInboxCapacity,
                                actualMaxFrameRejections,
                                actualPoisonMinEscalationWindowMillis,
                                actualCatchUpCapGapMinEscalationWindowMillis,
                                symbolDictReset,
                                actualSymbolDictResetThreshold,
                                actualSymbolDictResetMaxWaitMillis,
                                keepaliveIntervalMillis,
                                ownedBy,
                                actualSchemaMode,
                                actualSchemaWaitMillis,
                                actualSchemaTtlMillis,
                                // A failed connect closes the client it owns, so each pass needs its own.
                                managedDiscoveryConfig != null
                                        ? new CoordinatorDiscoveryClient(managedDiscoveryConfig)
                                        : managedDiscoveryClient,
                                managedLookupTimeoutMillis,
                                managedDiscoveryConfig != null
                        );
                    } catch (UnreplayableSlotException e) {
                        // The one failure build() recovers from. The slot's frames reference ids
                        // that nothing still holds, so they can never go on the wire -- but that is
                        // no reason to take the producer down with them. Before this, the throw
                        // escaped build() and, because senderId is stable and a not-fully-drained
                        // slot is retained on close, every retry re-recovered the same slot and
                        // threw again: the application could not construct a Sender at all, so it
                        // could not even BUFFER new rows. An already-lost batch became an unbounded
                        // outage of everything after it.
                        //
                        // Set the slot aside instead, keep its bytes for forensics and resend, and
                        // start the producer on a clean one. Once only: a second such failure would
                        // mean the FRESH slot is unreplayable, which cannot happen, so let it out
                        // rather than loop.
                        if (quarantined || slotPath == null) {
                            try {
                                // close(false): we still hold the logical slot lock.
                                cursorEngine.close(false);
                            } catch (Throwable ignored) {
                                // best-effort
                            }
                            throw e;
                        }
                        quarantined = true;
                        cursorEngine = quarantineTornSlot(
                                cursorEngine, e, sfDir, senderId, slotPath, actualSfMaxSegmentBytes,
                                actualSfMaxTotalBytes, sfSharedBudget, actualSfAppendDeadlineNanos,
                                actualSfSyncIntervalNanos, errorHandler);
                    } catch (Throwable t) {
                        // connect() failed before ownership of cursorEngine
                        // transferred — close it ourselves. close(false)
                        // because logicalSlotLock is still held here: a fresh
                        // slot is fully drained, so the default close would
                        // unlink the very lock file this scope holds.
                        try {
                            cursorEngine.close(false);
                        } catch (Throwable ignored) {
                            // best-effort
                        }
                        throw t;
                    }
                }
            }
            // connect() succeeded — `connected` now owns cursorEngine
            // via setCursorEngine(engine, true). From here on, ANY
            // failure must close `connected` (which closes the engine
            // through ownsCursorEngine), not cursorEngine directly:
            // closing the engine alone would leak the I/O thread,
            // dispatcher daemon, drainer pool, microbatch buffers and
            // WebSocketClient inside the abandoned `connected`.
            connected.setTransactional(transactional);
            try {
                final String rebuildSfDir = sfDir;
                final String rebuildSenderId = senderId;
                final SenderErrorHandler buildTimeHandler = errorHandler;
                // A rebuilt engine charges the same budget as the one it replaces,
                // so a pooled sender stays under the pool's cap across a recycle.
                final SegmentBudget rebuildSharedBudget = sfSharedBudget;
                // The recycle holds the slot's logical lock across its whole swap
                // (QwpWebSocketSender.recycleForDictReset step 0), so the rebuild
                // constructs under that lock and must not take it again.
                connected.setEngineRebuildFactory(new QwpWebSocketSender.EngineRebuildFactory() {
                    @Override
                    public CursorSendEngine rebuild() {
                        return rebuild(buildTimeHandler);
                    }

                    @Override
                    public CursorSendEngine rebuild(SenderErrorHandler liveHandler) {
                        return LineSenderBuilder.constructEngineOnSlotLocked(
                                rebuildSfDir, rebuildSenderId, slotPath,
                                actualSfMaxSegmentBytes, actualSfMaxTotalBytes, rebuildSharedBudget,
                                actualSfAppendDeadlineNanos, actualSfSyncIntervalNanos,
                                liveHandler).engine;
                    }
                });
                // Install the drainer listener BEFORE startOrphanDrainers
                // below: drainers must see the listener at submit time so
                // no early drainer event is lost to a late installation.
                if (drainerListener != null) {
                    connected.setDrainerListener(drainerListener);
                }
                // Once the foreground sender is up, dispatch drainers
                // for any sibling orphan slots. Scan AFTER we acquire
                // our own slot lock so we never accidentally try to
                // adopt our own data; the OrphanScanner.scan filter
                // also excludes our sender_id.
                if (drainOrphans && sfDir != null) {
                    io.questdb.client.std.ObjList<String> orphans =
                            io.questdb.client.cutlass.qwp.client.sf.cursor.OrphanScanner
                                    .scan(sfDir, senderId, orphanDrainBase, orphanDrainSlotCount);
                    if (orphans.size() > 0) {
                        org.slf4j.LoggerFactory.getLogger(LineSenderBuilder.class)
                                .info("dispatching drainers for {} orphan slot(s) under {} "
                                                + "(max_background_drainers={})",
                                        orphans.size(), sfDir, maxBackgroundDrainers);
                        connected.startOrphanDrainers(
                                orphans,
                                maxBackgroundDrainers,
                                actualSfMaxSegmentBytes,
                                actualSfMaxTotalBytes,
                                actualSfSyncIntervalNanos);
                    }
                }
                return connected;
            } catch (Throwable t) {
                try {
                    connected.close();
                } catch (Throwable ignored) {
                    // best-effort
                }
                throw t;
            }
        }

        private Supplier<String> buildWebSocketAuthHeader(HttpTokenProvider provider) {
            // A constant credential goes through fixedAuthHeader, not a bare lambda: the tag is what lets
            // the store-and-forward drainer tell a permanently-wrong password from a rotating token that a
            // fresh pull can repair, and so decide whether a 401 may quarantine an orphan slot for good.
            if (username != null && password != null) {
                String credentials = username + ":" + password;
                String header = "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
                return QwpWebSocketSender.fixedAuthHeader(header);
            }
            if (httpToken != null) {
                String header = "Bearer " + httpToken;
                return QwpWebSocketSender.fixedAuthHeader(header);
            }
            if (provider != null) {
                // Pull a fresh token at each (re)handshake so a long-lived WebSocket follows token refreshes.
                // The supplier snapshots and validates every pull (validateToken rejects a null/empty/blank
                // return, or a token carrying a control or non-ASCII char, rather than send a malformed or
                // CR/LF-injected "Bearer " header), and it carries the provider's onTokenRejected back-channel
                // that the connect walk uses for its one retry after a 401.
                return QwpWebSocketSender.tokenProviderAuthHeader(provider);
            }
            return null;
        }

        private void configureDefaults() {
            if (protocol == PARAMETER_NOT_SET_EXPLICITLY) {
                protocol = PROTOCOL_TCP;
            }
            if (bufferCapacity == PARAMETER_NOT_SET_EXPLICITLY) {
                bufferCapacity = DEFAULT_BUFFER_CAPACITY;
            }
            if (maximumBufferCapacity == PARAMETER_NOT_SET_EXPLICITLY) {
                maximumBufferCapacity = protocol == PROTOCOL_HTTP ? DEFAULT_MAXIMUM_BUFFER_CAPACITY : bufferCapacity;
            }
            int defaultPort;
            if (protocol == PROTOCOL_HTTP) {
                defaultPort = DEFAULT_HTTP_PORT;
            } else if (protocol == PROTOCOL_UDP) {
                defaultPort = DEFAULT_UDP_PORT;
            } else if (protocol == PROTOCOL_WEBSOCKET) {
                defaultPort = DEFAULT_WEBSOCKET_PORT;
            } else {
                defaultPort = DEFAULT_TCP_PORT;
            }
            int hostsCount = (managedDiscoveryClient != null || managedDiscoveryConnectConfig != null)
                    ? hosts.size()
                    : Math.max(hosts.size(), 1);
            for (int i = 0, n = ports.size(); i < n; i++) {
                if (ports.getQuick(i) == PORT_NOT_SET) {
                    ports.set(i, defaultPort);
                }
            }
            while (ports.size() < hostsCount) {
                ports.add(defaultPort);
            }
            if (tlsValidationMode == null) {
                tlsValidationMode = TlsValidationMode.DEFAULT;
            }
            if (protocol == PROTOCOL_TCP && protocolVersion == PARAMETER_NOT_SET_EXPLICITLY) {
                // keep protocol_version = 1 as default when use does not set protocol_version explicit for tcp/tcps protocol.
                protocolVersion = PROTOCOL_VERSION_V1;
            }
            if (maxNameLength == PARAMETER_NOT_SET_EXPLICITLY) {
                maxNameLength = DEFAULT_MAX_NAME_LEN;
            }
            if (maxBackoffMillis == PARAMETER_NOT_SET_EXPLICITLY && protocol == PROTOCOL_HTTP) {
                maxBackoffMillis = DEFAULT_MAX_BACKOFF_MILLIS;
            }
        }

        /**
         * Configure SenderBuilder from a configuration string.
         * <br>
         * This allows to use a configuration string as a template and amend it with additional configuration options.
         * <br>
         * It does not allow to override already configured options and throws an exception if you try to do so.
         * <br>
         *
         * @param configurationString configuration string
         * @return this instance for method chaining
         * @see #fromConfig(CharSequence)
         */
        private LineSenderBuilder fromConfig(CharSequence configurationString) {
            return fromConfig(configurationString, null, true);
        }

        private LineSenderBuilder fromConfig(
                CharSequence configurationString,
                ManagedDiscoveryClient sharedDiscoveryClient,
                boolean validateDiscoveryPem
        ) {
            return fromConfig(configurationString, sharedDiscoveryClient, validateDiscoveryPem, true);
        }

        private LineSenderBuilder fromConfig(
                CharSequence configurationString,
                ManagedDiscoveryClient sharedDiscoveryClient,
                boolean validateDiscoveryPem,
                boolean requireTokenProviderFactory
        ) {
            if (Chars.isBlank(configurationString)) {
                throw new LineSenderException("configuration string cannot be empty nor null");
            }
            StringSink sink = new StringSink();
            int pos = ConfStringParser.of(configurationString, sink);
            if (pos < 0) {
                throw new LineSenderException("invalid configuration string: ").put(sink);
            }
            if (Chars.equals("http", sink)) {
                if (tlsEnabled) {
                    throw new LineSenderException("cannot use http protocol when TLS is enabled. use https instead");
                }
                http();
            } else if (Chars.equals("tcp", sink)) {
                if (tlsEnabled) {
                    throw new LineSenderException("cannot use tcp protocol when TLS is enabled. use tcps instead");
                }
                tcp();
            } else if (Chars.equals("https", sink)) {
                http();
                tlsEnabled = true;
                tlsEnabledExplicitly = true;
            } else if (Chars.equals("tcps", sink)) {
                tcp();
                tlsEnabled = true;
                tlsEnabledExplicitly = true;
            } else if (Chars.equals("ws", sink)) {
                if (tlsEnabled) {
                    throw new LineSenderException("cannot use ws protocol when TLS is enabled. use wss instead");
                }
                websocket();
            } else if (Chars.equals("wss", sink)) {
                websocket();
                tlsEnabled = true;
                tlsEnabledExplicitly = true;
            } else if (Chars.equals("udp", sink)) {
                udp();
            } else if (Chars.equals("udps", sink)) {
                throw new LineSenderException("TLS is not supported for UDP");
            } else {
                throw new LineSenderException("invalid schema [schema=").put(ConfigErrorText.name(sink)).put(", supported-schemas=[http, https, tcp, tcps, ws, wss, udp]]");
            }

            if (protocol == PROTOCOL_WEBSOCKET) {
                return fromConfigWebSocket(
                        configurationString,
                        sharedDiscoveryClient,
                        validateDiscoveryPem,
                        requireTokenProviderFactory
                );
            }

            String tcpToken = null;
            String user = null;
            String password = null;

            // We need the autoFlushBytesSet and initBufSizeSet flags, because auto_flush_bytes and init_buf_size params
            // share the same SenderBuilder field. TCP transport allows both to be set as long as they have the same
            // value. At the same time, we want to fail when the same parameter is set twice.
            boolean initBufSizeSet = false;
            boolean autoFlushBytesSet = false;
            while (ConfStringParser.hasNext(configurationString, pos)) {
                pos = ConfStringParser.nextKey(configurationString, pos, sink);
                if (pos < 0) {
                    throw new LineSenderException("invalid configuration string [error=").put(sink).put(']');
                }
                if (Chars.equals("addr", sink)) {
                    pos = getValue(configurationString, pos, sink, "address");
                    checkSeparated("addr", sink);
                    int defaultPort = protocol == PROTOCOL_HTTP ? DEFAULT_HTTP_PORT
                            : protocol == PROTOCOL_UDP ? DEFAULT_UDP_PORT
                              : protocol == PROTOCOL_WEBSOCKET ? DEFAULT_WEBSOCKET_PORT
                                : DEFAULT_TCP_PORT;
                    int valLen = sink.length();
                    int entryStart = 0;
                    for (int i = 0; i <= valLen; i++) {
                        if (i == valLen || sink.charAt(i) == ',') {
                            int s = entryStart;
                            int e = i;
                            while (s < e && Character.isWhitespace(sink.charAt(s))) s++;
                            while (e > s && Character.isWhitespace(sink.charAt(e - 1))) e--;
                            if (s == e) {
                                throw new LineSenderException("empty addr entry");
                            }
                            addAddressEntry(sink, s, e, defaultPort);
                            entryStart = i + 1;
                        }
                    }
                } else if (Chars.equals("user", sink)) {
                    // deprecated key: user, new key: username
                    pos = getValue(configurationString, pos, sink, "user");
                    if (protocol == PROTOCOL_UDP) {
                        throw new LineSenderException("username is not supported for UDP transport");
                    }
                    user = sink.toString();
                } else if (Chars.equals("username", sink)) {
                    pos = getValue(configurationString, pos, sink, "username");
                    if (protocol == PROTOCOL_UDP) {
                        throw new LineSenderException("username is not supported for UDP transport");
                    }
                    user = sink.toString();
                } else if (Chars.equals("pass", sink)) {
                    // deprecated key: pass, new key: password
                    pos = getValue(configurationString, pos, sink, "pass");
                    if (protocol == PROTOCOL_TCP) {
                        throw new LineSenderException("password is not supported for TCP protocol");
                    } else if (protocol == PROTOCOL_UDP) {
                        throw new LineSenderException("password is not supported for UDP transport");
                    }
                    password = sink.toString();
                } else if (Chars.equals("password", sink)) {
                    pos = getValue(configurationString, pos, sink, "password");
                    if (protocol == PROTOCOL_TCP) {
                        throw new LineSenderException("password is not supported for TCP protocol");
                    } else if (protocol == PROTOCOL_UDP) {
                        throw new LineSenderException("password is not supported for UDP transport");
                    }
                    password = sink.toString();
                } else if (Chars.equals("tls_verify", sink)) {
                    pos = getValue(configurationString, pos, sink, "tls_verify");
                    if (tlsValidationMode != null) {
                        throw new LineSenderException("tls_verify was already configured");
                    }
                    if (Chars.equals("on", sink)) {
                        tlsValidationMode = TlsValidationMode.DEFAULT;
                    } else if (Chars.equals("unsafe_off", sink)) {
                        tlsValidationMode = TlsValidationMode.INSECURE;
                    } else {
                        throw new LineSenderException("invalid tls_verify [value=").put(ConfigErrorText.value(sink)).put(", allowed-values=[on, unsafe_off]]");
                    }
                } else if (Chars.equals("tls_roots", sink)) {
                    pos = getValue(configurationString, pos, sink, "tls_roots");
                    if (trustStorePath != null) {
                        throw new LineSenderException("tls_roots was already configured");
                    }
                    checkSeparated("tls_roots", sink);
                    trustStorePath = sink.toString();
                } else if (Chars.equals("tls_roots_password", sink)) {
                    pos = getValue(configurationString, pos, sink, "tls_roots_password");
                    if (trustStorePassword != null) {
                        throw new LineSenderException("tls_roots_password was already configured");
                    }
                    trustStorePassword = new char[sink.length()];
                    for (int i = 0, n = sink.length(); i < n; i++) {
                        trustStorePassword[i] = sink.charAt(i);
                    }
                } else if (Chars.equals("token", sink)) {
                    pos = getValue(configurationString, pos, sink, "token");
                    if (protocol == PROTOCOL_TCP) {
                        tcpToken = sink.toString();
                        // will configure later, we need to know a keyId first
                    } else if (protocol == PROTOCOL_UDP) {
                        throw new LineSenderException("token is not supported for UDP transport");
                    } else {
                        httpToken(sink.toString());
                    }
                } else if (Chars.equals("retry_timeout", sink)) {
                    pos = getValue(configurationString, pos, sink, "retry_timeout");
                    int timeout = parseIntValue(sink, "retry_timeout");
                    retryTimeoutMillis(timeout);
                } else if (Chars.equals("max_buf_size", sink)) {
                    pos = getValue(configurationString, pos, sink, "max_buf_size");
                    int maxBufferSize = parseSizeIntValue(sink, "max_buf_size");
                    maxBufferCapacity(maxBufferSize);
                } else if (Chars.equals("max_name_len", sink)) {
                    pos = getValue(configurationString, pos, sink, "max_name_len");
                    int len = parseIntValue(sink, "max_name_len");
                    maxNameLength(len);
                } else if (Chars.equals("init_buf_size", sink)) {
                    pos = getValue(configurationString, pos, sink, "init_buf_size");
                    int initBufSize = parseSizeIntValue(sink, "init_buf_size");
                    if (autoFlushBytesSet) {
                        assert protocol == PROTOCOL_TCP;
                        if (initBufSize != bufferCapacity) {
                            throw new LineSenderException("TCP transport requires init_buf_size and auto_flush_bytes to be set to the same value [init_buf_size=").put(initBufSize).put(", auto_flush_bytes=").put(bufferCapacity).put(']');
                        }
                    } else {
                        bufferCapacity(initBufSize);
                    }
                    initBufSizeSet = true;
                } else if (Chars.equals("auto_flush_rows", sink)) {
                    pos = getValue(configurationString, pos, sink, "auto_flush_rows");
                    int autoFlushRows;
                    if (Chars.equalsIgnoreCase("off", sink)) {
                        autoFlushRows = 0;
                    } else {
                        autoFlushRows = parseIntValue(sink, "auto_flush_rows");
                        if (autoFlushRows < 1) {
                            throw new LineSenderException("invalid auto_flush_rows [value=").put(autoFlushRows).put("]");
                        }
                    }
                    autoFlushRows(autoFlushRows);
                } else if (Chars.equals("auto_flush_interval", sink)) {
                    pos = getValue(configurationString, pos, sink, "auto_flush_interval");
                    int autoFlushInterval;
                    if (Chars.equalsIgnoreCase("off", sink)) {
                        autoFlushInterval = Integer.MAX_VALUE;
                    } else {
                        autoFlushInterval = parseIntValue(sink, "auto_flush_interval");
                        if (autoFlushInterval < 1) {
                            throw new LineSenderException("invalid auto_flush_interval [value=").put(autoFlushInterval).put("]");
                        }
                    }
                    autoFlushIntervalMillis(autoFlushInterval);
                } else if (Chars.equals("auto_flush_bytes", sink)) {
                    if (protocol != PROTOCOL_TCP && protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("auto_flush_bytes is only supported for TCP and WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "auto_flush_bytes");
                    if (protocol == PROTOCOL_TCP) {
                        if (Chars.equalsIgnoreCase("off", sink)) {
                            throw new LineSenderException("TCP transport must have auto_flush_bytes enabled");
                        }
                        int autoFlushBytes = parseIntValue(sink, "auto_flush_bytes");
                        if (initBufSizeSet) {
                            if (autoFlushBytes != bufferCapacity) {
                                throw new LineSenderException("TCP transport requires init_buf_size and auto_flush_bytes to be set to the same value [init_buf_size=").put(bufferCapacity).put(", auto_flush_bytes=").put(autoFlushBytes).put(']');
                            }
                        } else {
                            bufferCapacity(autoFlushBytes);
                        }
                    } else {
                        if (Chars.equalsIgnoreCase("off", sink)) {
                            autoFlushBytes(0);
                        } else {
                            int autoFlushBytes = parseIntValue(sink, "auto_flush_bytes");
                            autoFlushBytes(autoFlushBytes);
                        }
                    }
                    autoFlushBytesSet = true;
                } else if (Chars.equals("auto_flush", sink)) {
                    pos = getValue(configurationString, pos, sink, "auto_flush");
                    if (Chars.equalsIgnoreCase("off", sink)) {
                        disableAutoFlush();
                    } else if (!Chars.equalsIgnoreCase("on", sink)) {
                        throw new LineSenderException("invalid auto_flush [value=").put(ConfigErrorText.value(sink)).put(", allowed-values=[on, off]]");
                    }
                } else if (Chars.equals("request_timeout", sink)) {
                    pos = getValue(configurationString, pos, sink, "request_timeout");
                    int requestTimeout = parseIntValue(sink, "request_timeout");
                    httpTimeoutMillis(requestTimeout);
                } else if (Chars.equals("connect_timeout", sink)) {
                    pos = getValue(configurationString, pos, sink, "connect_timeout");
                    connectTimeoutMillis(parseIntValue(sink, "connect_timeout"));
                } else if (Chars.equals("request_min_throughput", sink)) {
                    pos = getValue(configurationString, pos, sink, "request_min_throughput");
                    int requestMinThroughput = parseIntValue(sink, "request_min_throughput");
                    minRequestThroughput(requestMinThroughput);
                } else if (Chars.equals("protocol_version", sink)) {
                    pos = getValue(configurationString, pos, sink, "protocol_version");
                    if (!Chars.equalsIgnoreCase("auto", sink)) {
                        int protocolVersion = parseIntValue(sink, "protocol_version");
                        protocolVersion(protocolVersion);
                    }
                } else if (Chars.equals("owned_by", sink)) {
                    // ws/wss strings never reach this parser, see fromConfigWebSocket()
                    throw new LineSenderException("owned_by is only supported for WebSocket transport");
                } else if (Chars.equals("request_durable_ack", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("request_durable_ack is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "request_durable_ack");
                    int tiers = DurableAckTiers.parseConfigValue(sink);
                    if (tiers < 0) {
                        throw new LineSenderException("invalid request_durable_ack [value=").put(sink).put(", allowed-values=[on, off, local, replicated, local,replicated]]");
                    }
                    requestDurableAckTiers(tiers);
                } else if (Chars.equals("transaction", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("transaction is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "transaction");
                    if (Chars.equalsIgnoreCase("on", sink)) {
                        transactional(true);
                    } else if (Chars.equalsIgnoreCase("off", sink)) {
                        transactional(false);
                    } else {
                        throw new LineSenderException("invalid transaction [value=").put(sink).put(", allowed-values=[on, off]]");
                    }
                } else if (Chars.equals("sf_dir", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_dir is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_dir");
                    storeAndForwardDir(sink.toString());
                } else if (Chars.equals("sender_id", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sender_id is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sender_id");
                    senderId(sink.toString());
                } else if (Chars.equals("sf_max_segment_bytes", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_max_segment_bytes is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_max_segment_bytes");
                    storeAndForwardMaxSegmentBytes(parseSizeValue(sink, "sf_max_segment_bytes"));
                } else if (Chars.equals("sf_max_total_bytes", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_max_total_bytes is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_max_total_bytes");
                    storeAndForwardMaxTotalBytes(parseSizeValue(sink, "sf_max_total_bytes"));
                } else if (Chars.equals("sf_durability", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_durability is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_durability");
                    storeAndForwardDurability(parseDurabilityValue(sink));
                } else if (Chars.equals("sf_sync_interval_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_sync_interval_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_sync_interval_millis");
                    storeAndForwardSyncIntervalMillis(parseLongValue(sink, "sf_sync_interval_millis"));
                } else if (Chars.equals("close_flush_timeout_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("close_flush_timeout_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "close_flush_timeout_millis");
                    closeFlushTimeoutMillis(parseLongValue(sink, "close_flush_timeout_millis"));
                } else if (Chars.equals("auth_timeout_ms", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("auth_timeout_ms is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "auth_timeout_ms");
                    authTimeoutMillis(parseLongValue(sink, "auth_timeout_ms"));
                } else if (Chars.equals("durable_ack_keepalive_interval_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException(
                                "durable_ack_keepalive_interval_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "durable_ack_keepalive_interval_millis");
                    durableAckKeepaliveIntervalMillis(parseLongValue(sink, "durable_ack_keepalive_interval_millis"));
                } else if (Chars.equals("keepalive_interval_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("keepalive_interval_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "keepalive_interval_millis");
                    keepaliveIntervalMillis(parseLongValue(sink, "keepalive_interval_millis"));
                } else if (Chars.equals("reconnect_max_duration_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("reconnect_max_duration_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "reconnect_max_duration_millis");
                    reconnectMaxDurationMillis(parseLongValue(sink, "reconnect_max_duration_millis"));
                } else if (Chars.equals("reconnect_initial_backoff_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("reconnect_initial_backoff_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "reconnect_initial_backoff_millis");
                    reconnectInitialBackoffMillis(parseLongValue(sink, "reconnect_initial_backoff_millis"));
                } else if (Chars.equals("max_frame_rejections", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("max_frame_rejections is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "max_frame_rejections");
                    maxFrameRejections(parseIntValue(sink, "max_frame_rejections"));
                } else if (Chars.equals("poison_min_escalation_window_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("poison_min_escalation_window_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "poison_min_escalation_window_millis");
                    poisonMinEscalationWindowMillis(parseLongValue(sink, "poison_min_escalation_window_millis"));
                } else if (Chars.equals("catch_up_cap_gap_min_escalation_window_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("catch_up_cap_gap_min_escalation_window_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "catch_up_cap_gap_min_escalation_window_millis");
                    catchUpCapGapMinEscalationWindowMillis(parseLongValue(sink, "catch_up_cap_gap_min_escalation_window_millis"));
                } else if (Chars.equals("symbol_dict_reset", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("symbol_dict_reset is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "symbol_dict_reset");
                    if (Chars.equalsIgnoreCase("on", sink)) {
                        symbolDictReset(true);
                    } else if (Chars.equalsIgnoreCase("off", sink)) {
                        symbolDictReset(false);
                    } else {
                        throw new LineSenderException("invalid symbol_dict_reset [value=").put(sink).put(", allowed-values=[on, off]]");
                    }
                } else if (Chars.equals("symbol_dict_reset_threshold", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("symbol_dict_reset_threshold is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "symbol_dict_reset_threshold");
                    symbolDictResetThreshold(parseIntValue(sink, "symbol_dict_reset_threshold"));
                } else if (Chars.equals("symbol_dict_reset_max_wait_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("symbol_dict_reset_max_wait_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "symbol_dict_reset_max_wait_millis");
                    symbolDictResetMaxWaitMillis(parseLongValue(sink, "symbol_dict_reset_max_wait_millis"));
                } else if (Chars.equals("initial_connect_retry", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("initial_connect_retry is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "initial_connect_retry");
                    if (Chars.equalsIgnoreCase("on", sink) || Chars.equalsIgnoreCase("true", sink)
                            || Chars.equalsIgnoreCase("sync", sink)) {
                        initialConnectMode(InitialConnectMode.SYNC);
                    } else if (Chars.equalsIgnoreCase("off", sink) || Chars.equalsIgnoreCase("false", sink)) {
                        initialConnectMode(InitialConnectMode.OFF);
                    } else if (Chars.equalsIgnoreCase("async", sink)) {
                        initialConnectMode(InitialConnectMode.ASYNC);
                    } else {
                        throw new LineSenderException("invalid initial_connect_retry [value=").put(sink).put(", allowed-values=[on, off, true, false, sync, async]]");
                    }
                } else if (Chars.equals("schema_mode", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("schema_mode is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "schema_mode");
                    schemaMode(parseSchemaModeValue(sink));
                } else if (Chars.equals("schema_ttl_millis", sink)) {
                    throw new LineSenderException("schema_ttl_millis is only supported for WebSocket transport");
                } else if (Chars.equals("schema_wait_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("schema_wait_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "schema_wait_millis");
                    schemaWaitMillis(parseLongValue(sink, "schema_wait_millis"));
                } else if (Chars.equals("sf_append_deadline_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("sf_append_deadline_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "sf_append_deadline_millis");
                    sfAppendDeadlineMillis(parseLongValue(sink, "sf_append_deadline_millis"));
                } else if (Chars.equals("drain_orphans", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("drain_orphans is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "drain_orphans");
                    if (Chars.equalsIgnoreCase("on", sink) || Chars.equalsIgnoreCase("true", sink)) {
                        drainOrphans(true);
                    } else if (Chars.equalsIgnoreCase("off", sink) || Chars.equalsIgnoreCase("false", sink)) {
                        drainOrphans(false);
                    } else {
                        throw new LineSenderException("invalid drain_orphans [value=").put(sink).put(", allowed-values=[on, off, true, false]]");
                    }
                } else if (Chars.equals("max_background_drainers", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("max_background_drainers is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "max_background_drainers");
                    maxBackgroundDrainers(parseIntValue(sink, "max_background_drainers"));
                } else if (Chars.equals("error_inbox_capacity", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("error_inbox_capacity is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "error_inbox_capacity");
                    errorInboxCapacity(parseIntValue(sink, "error_inbox_capacity"));
                } else if (Chars.equals("connection_listener_inbox_capacity", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("connection_listener_inbox_capacity is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "connection_listener_inbox_capacity");
                    connectionListenerInboxCapacity(parseIntValue(sink, "connection_listener_inbox_capacity"));
                } else if (Chars.equals("reconnect_max_backoff_millis", sink)) {
                    if (protocol != PROTOCOL_WEBSOCKET) {
                        throw new LineSenderException("reconnect_max_backoff_millis is only supported for WebSocket transport");
                    }
                    pos = getValue(configurationString, pos, sink, "reconnect_max_backoff_millis");
                    reconnectMaxBackoffMillis(parseLongValue(sink, "reconnect_max_backoff_millis"));
                } else if (Chars.equals("max_datagram_size", sink)) {
                    pos = getValue(configurationString, pos, sink, "max_datagram_size");
                    int mds = parseIntValue(sink, "max_datagram_size");
                    maxDatagramSize(mds);
                } else if (Chars.equals("multicast_ttl", sink)) {
                    pos = getValue(configurationString, pos, sink, "multicast_ttl");
                    int ttl = parseIntValue(sink, "multicast_ttl");
                    multicastTtl(ttl);
                } else if (Chars.equals("zone", sink)) {
                    // failover.md §1.1: zone= is egress-only effective. Ingress is
                    // zone-blind (pinned to v1) and silently accepts the key so
                    // the same connect string works on both sides.
                    pos = getValue(configurationString, pos, sink, "zone");
                } else if (Chars.equals("buffer_pool_size", sink)
                        || Chars.equals("client_id", sink)
                        || Chars.equals("compression", sink)
                        || Chars.equals("compression_level", sink)
                        || Chars.equals("failover", sink)
                        || Chars.equals("failover_backoff_initial_ms", sink)
                        || Chars.equals("failover_backoff_max_ms", sink)
                        || Chars.equals("failover_max_attempts", sink)
                        || Chars.equals("failover_max_duration_ms", sink)
                        || Chars.equals("initial_credit", sink)
                        || Chars.equals("max_batch_rows", sink)
                        || Chars.equals("target", sink)) {
                    // connect-string.md "Query client keys" and "Multi-host failover":
                    // these keys configure the QwpQueryClient (egress) only. The
                    // Sender silently consumes them so the same connect string can be
                    // shared between the Sender and the QwpQueryClient without an
                    // "unknown configuration key" error. Validation is the egress
                    // parser's job; the ingress parser does not interpret the value.
                    // Capture the key name before getValue clears the sink so a
                    // genuine value-parse error names the offending key.
                    String egressKey = Chars.toString(sink);
                    pos = getValue(configurationString, pos, sink, egressKey);
                } else if (Chars.equals("on_internal_error", sink)
                        || Chars.equals("on_parse_error", sink)
                        || Chars.equals("on_schema_error", sink)
                        || Chars.equals("on_security_error", sink)
                        || Chars.equals("on_server_error", sink)
                        || Chars.equals("on_write_error", sink)) {
                    // connect-string.md "Error handling": the on_*_error keys select
                    // the per-category error policy. The spec reserves them and
                    // directs new client implementations to accept them in the
                    // connect string. The Sender does not wire them to a policy yet,
                    // so it consumes them as an accepted no-op rather than rejecting
                    // them. Capture the key name before getValue clears the sink so a
                    // genuine value-parse error names the offending key.
                    String reservedKey = Chars.toString(sink);
                    pos = getValue(configurationString, pos, sink, reservedKey);
                } else if (Chars.equals("token_provider", sink)
                        || Chars.equals("azure_resource", sink)
                        || Chars.equals("azure_client_id", sink)
                        || Chars.equals("azure_credential", sink)) {
                    // Dynamic bearer credentials are defined for QWP over wss:: only (decision D9).
                    throw new LineSenderException(Chars.toString(sink)
                            + " is only supported with the wss:: schema (QWP over WebSocket)");
                } else {
                    // sf-client.md §4.6: parser must reject unknown keys.
                    // Forward-compat is via the spec, not silent ignore — silent
                    // ignore guarantees divergence across language clients.
                    throw new LineSenderException("unknown configuration key [key=").put(ConfigErrorText.name(sink)).put(']');
                }
            }
            if (hosts.size() == 0) {
                throw new LineSenderException("addr is missing");
            }
            if (trustStorePath == null && trustStorePassword != null) {
                throw new LineSenderException("tls_roots_password was configured, but tls_roots is missing");
            }
            if (trustStorePath != null && tlsValidationMode == TlsValidationMode.INSECURE) {
                throw new LineSenderException(TLS_ROOTS_INSECURE_CONFIG_ERROR);
            }
            if (protocol == PROTOCOL_HTTP || protocol == PROTOCOL_WEBSOCKET) {
                if (user != null) {
                    httpUsernamePassword(user, password);
                } else if (password != null) {
                    throw new LineSenderException("password is configured, but username is missing");
                }
            } else {
                if (user != null) {
                    enableAuth(user).authToken(tcpToken);
                } else if (tcpToken != null) {
                    throw new LineSenderException("TCP token is configured, but user is missing");
                }
            }
            return this;
        }

        /**
         * Configures the WebSocket (QWP) ingress path from a {@code ws}/{@code wss}
         * connect string, driven by {@link ConfigView} over the {@link ConfigSchema} registry.
         * The reject pass surfaces unknown keys (with a relocated-key hint for
         * legacy http/tcp/udp keys); {@link #validateWsConfig} runs the cross-key
         * checks; the rest applies through the existing fluent setters, feeding
         * the {@code PROTOCOL_WEBSOCKET} build path. Duplicate keys resolve
         * last-write-wins. {@link ConfigView}'s {@link IllegalArgumentException}s
         * surface as {@link LineSenderException} to keep the Sender contract.
         */
        private LineSenderBuilder fromConfigWebSocket(
                CharSequence configurationString,
                ManagedDiscoveryClient sharedDiscoveryClient,
                boolean validateDiscoveryPem,
                boolean requireTokenProviderFactory
        ) {
            try {
                ConfigString cs = ConfigString.parse(configurationString);
                ConfigView view = new ConfigView(cs);
                DiscoveryConnectConfig discConfig = validateWsConfig(cs, view, tlsEnabled);
                // Validates token_provider and its keys (wss:: only, exclusive with static credentials, a
                // supported provider) without fetching anything; build() acquires the provider.
                if (requireTokenProviderFactory) {
                    TokenProviderSpec spec = TokenProviderSpec.parse(view, tlsEnabled);
                    if (spec != null) {
                        if (httpTokenProvider != null) {
                            throw new LineSenderException("token_provider cannot be combined with an "
                                    + "application-supplied token provider");
                        }
                        tokenProviderSpec = spec;
                    }
                } else {
                    TokenProviderSpec.validateSyntax(view, tlsEnabled);
                }

                if (discConfig != null) {
                    this.managedDiscoveryConnectConfig = discConfig;
                } else {
                    view.getHostPorts("addr", DEFAULT_WEBSOCKET_PORT, this::appendAddress);
                }

                StringSink v = new StringSink();
                String s;

                String token = view.getStr("token");
                if (token != null) {
                    httpToken(token);
                }
                String user = view.getStr("username");
                if (user != null) {
                    httpUsernamePassword(user, view.getStr("password"));
                }

                s = view.getEnum("tls_verify");
                if (s != null) {
                    tlsValidationMode = "on".equals(s) ? TlsValidationMode.DEFAULT : TlsValidationMode.INSECURE;
                }
                s = view.getStr("tls_roots");
                if (s != null) {
                    trustStorePath = s;
                }
                s = view.getStr("tls_roots_password");
                if (s != null) {
                    trustStorePassword = s.toCharArray();
                }
                if (view.has("auth_timeout_ms")) {
                    authTimeoutMillis(view.getLong("auth_timeout_ms", 0));
                }
                if (view.has("connect_timeout")) {
                    // getInt (not getLong + cast): connectTimeoutMillis takes an
                    // int, and an over-int value must reject, not wrap.
                    connectTimeoutMillis(view.getInt("connect_timeout", 0));
                }

                s = view.getStr("auto_flush_rows");
                if (s != null) {
                    int rows;
                    if (s.equalsIgnoreCase("off")) {
                        rows = 0;
                    } else {
                        v.clear();
                        v.put(s);
                        rows = parseIntValue(v, "auto_flush_rows");
                        if (rows < 1) {
                            throw new LineSenderException("invalid auto_flush_rows [value=").put(rows).put("]");
                        }
                    }
                    autoFlushRows(rows);
                }
                s = view.getStr("auto_flush_interval");
                if (s != null) {
                    int interval;
                    if (s.equalsIgnoreCase("off")) {
                        interval = Integer.MAX_VALUE;
                    } else {
                        v.clear();
                        v.put(s);
                        interval = parseIntValue(v, "auto_flush_interval");
                        if (interval < 1) {
                            throw new LineSenderException("invalid auto_flush_interval [value=").put(interval).put("]");
                        }
                    }
                    autoFlushIntervalMillis(interval);
                }
                s = view.getStr("auto_flush_bytes");
                if (s != null) {
                    if (s.equalsIgnoreCase("off")) {
                        autoFlushBytes(0);
                    } else {
                        v.clear();
                        v.put(s);
                        autoFlushBytes(parseIntValue(v, "auto_flush_bytes"));
                    }
                }
                s = view.getStr("auto_flush");
                if (s != null) {
                    if (s.equalsIgnoreCase("off")) {
                        disableAutoFlush();
                    } else if (!s.equalsIgnoreCase("on")) {
                        throw new LineSenderException("invalid auto_flush [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off]]");
                    }
                }

                if (view.has("max_name_len")) {
                    maxNameLength(wsInt(view, v, "max_name_len"));
                }
                if (view.has("max_background_drainers")) {
                    maxBackgroundDrainers(wsInt(view, v, "max_background_drainers"));
                }
                if (view.has("error_inbox_capacity")) {
                    errorInboxCapacity(wsInt(view, v, "error_inbox_capacity"));
                }
                if (view.has("connection_listener_inbox_capacity")) {
                    connectionListenerInboxCapacity(wsInt(view, v, "connection_listener_inbox_capacity"));
                }
                if (view.has("close_flush_timeout_millis")) {
                    closeFlushTimeoutMillis(wsLong(view, v, "close_flush_timeout_millis"));
                }
                if (view.has("durable_ack_keepalive_interval_millis")) {
                    durableAckKeepaliveIntervalMillis(wsLong(view, v, "durable_ack_keepalive_interval_millis"));
                }
                if (view.has("keepalive_interval_millis")) {
                    keepaliveIntervalMillis(wsLong(view, v, "keepalive_interval_millis"));
                }
                if (view.has("reconnect_max_duration_millis")) {
                    reconnectMaxDurationMillis(wsLong(view, v, "reconnect_max_duration_millis"));
                }
                if (view.has("reconnect_initial_backoff_millis")) {
                    reconnectInitialBackoffMillis(wsLong(view, v, "reconnect_initial_backoff_millis"));
                }
                if (view.has("reconnect_max_backoff_millis")) {
                    reconnectMaxBackoffMillis(wsLong(view, v, "reconnect_max_backoff_millis"));
                }
                if (view.has("max_frame_rejections")) {
                    maxFrameRejections(wsInt(view, v, "max_frame_rejections"));
                }
                if (view.has("poison_min_escalation_window_millis")) {
                    poisonMinEscalationWindowMillis(wsLong(view, v, "poison_min_escalation_window_millis"));
                }
                if (view.has("catch_up_cap_gap_min_escalation_window_millis")) {
                    catchUpCapGapMinEscalationWindowMillis(wsLong(view, v, "catch_up_cap_gap_min_escalation_window_millis"));
                }
                if (view.has("symbol_dict_reset_threshold")) {
                    symbolDictResetThreshold(wsInt(view, v, "symbol_dict_reset_threshold"));
                }
                if (view.has("symbol_dict_reset_max_wait_millis")) {
                    symbolDictResetMaxWaitMillis(wsLong(view, v, "symbol_dict_reset_max_wait_millis"));
                }
                if (view.has("sf_append_deadline_millis")) {
                    sfAppendDeadlineMillis(wsLong(view, v, "sf_append_deadline_millis"));
                }
                if (view.has("schema_ttl_millis")) {
                    schemaTtlMillis(wsLong(view, v, "schema_ttl_millis"));
                }
                if (view.has("schema_wait_millis")) {
                    schemaWaitMillis(wsLong(view, v, "schema_wait_millis"));
                }
                s = view.getStr("schema_mode");
                if (s != null) {
                    v.clear();
                    v.put(s);
                    schemaMode(parseSchemaModeValue(v));
                }
                if (view.has("sf_max_segment_bytes")) {
                    storeAndForwardMaxSegmentBytes(wsSize(view, v, "sf_max_segment_bytes"));
                }
                if (view.has("sf_max_total_bytes")) {
                    storeAndForwardMaxTotalBytes(wsSize(view, v, "sf_max_total_bytes"));
                }
                if (view.has("sf_sync_interval_millis")) {
                    storeAndForwardSyncIntervalMillis(wsLong(view, v, "sf_sync_interval_millis"));
                }

                s = view.getStr("sf_dir");
                if (s != null) {
                    ConfigErrorText.checkSeparated("sf_dir", s);
                    storeAndForwardDir(s);
                }
                s = view.getStr("sender_id");
                if (s != null) {
                    ConfigErrorText.checkSeparated("sender_id", s);
                    senderId(s);
                }
                s = view.getStr("sf_durability");
                if (s != null) {
                    v.clear();
                    v.put(s);
                    storeAndForwardDurability(parseDurabilityValue(v));
                }
                s = view.getStr("transaction");
                if (s != null) {
                    if (s.equalsIgnoreCase("on")) {
                        transactional(true);
                    } else if (s.equalsIgnoreCase("off")) {
                        transactional(false);
                    } else {
                        throw new LineSenderException("invalid transaction [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off]]");
                    }
                }
                s = view.getStr("owned_by");
                if (s != null) {
                    ConfigErrorText.checkSeparated("owned_by", s);
                    ownedBy(s);
                }
                s = view.getStr("request_durable_ack");
                if (s != null) {
                    int tiers = DurableAckTiers.parseConfigValue(s);
                    if (tiers < 0) {
                        throw new LineSenderException("invalid request_durable_ack [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off, local, replicated, local,replicated]]");
                    }
                    requestDurableAckTiers(tiers);
                }
                s = view.getStr("drain_orphans");
                if (s != null) {
                    if (s.equalsIgnoreCase("on") || s.equalsIgnoreCase("true")) {
                        drainOrphans(true);
                    } else if (s.equalsIgnoreCase("off") || s.equalsIgnoreCase("false")) {
                        drainOrphans(false);
                    } else {
                        throw new LineSenderException("invalid drain_orphans [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off, true, false]]");
                    }
                }
                s = view.getStr("initial_connect_retry");
                if (s != null) {
                    if (s.equalsIgnoreCase("on") || s.equalsIgnoreCase("true") || s.equalsIgnoreCase("sync")) {
                        initialConnectMode(InitialConnectMode.SYNC);
                    } else if (s.equalsIgnoreCase("off") || s.equalsIgnoreCase("false")) {
                        initialConnectMode(InitialConnectMode.OFF);
                    } else if (s.equalsIgnoreCase("async")) {
                        initialConnectMode(InitialConnectMode.ASYNC);
                    } else {
                        throw new LineSenderException("invalid initial_connect_retry [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off, true, false, sync, async]]");
                    }
                }
                s = view.getStr("symbol_dict_reset");
                if (s != null) {
                    if (s.equalsIgnoreCase("on")) {
                        symbolDictReset(true);
                    } else if (s.equalsIgnoreCase("off")) {
                        symbolDictReset(false);
                    } else {
                        throw new LineSenderException("invalid symbol_dict_reset [value=").put(ConfigErrorText.value(s)).put(", allowed-values=[on, off]]");
                    }
                }
            } catch (IllegalArgumentException e) {
                throw new LineSenderException(e.getMessage());
            }
            if (managedDiscoveryConnectConfig != null) {
                if (sharedDiscoveryClient != null) {
                    useSharedManagedDiscovery(sharedDiscoveryClient);
                } else if (validateDiscoveryPem) {
                    // Fail closed at config time: verify coordinator endpoints, TLS roots, client cert/key, and SAN identity.
                    // Run outside the catch(IllegalArgumentException) block so CoordinatorDiscoveryConfig's own
                    // IllegalArgumentException / ManagedDiscoveryConfigException propagate with their exact types.
                    CoordinatorDiscoveryConfig.fromConnectString(
                            managedDiscoveryConnectConfig,
                            managedStorageNamespace,
                            managedDatabaseId
                    );
                }
            }
            return this;
        }

        /**
         * Validates the cross-key invariants of a WebSocket {@code ws}/{@code wss}
         * config without constructing a Sender. Shared by {@link #fromConfigWebSocket}
         * and the {@code QuestDB} facade's fail-fast build path. {@code tls} is true
         * for the {@code wss} schema. Mirrors the decisions the fluent build path
         * makes, so the ingress and egress sides reject the same config with the
         * same message.
         */
        static DiscoveryConnectConfig validateWsConfig(ConfigString cs, ConfigView view, boolean tls) {
            DiscoveryConnectConfig discConfig = DiscoveryConnectConfig.fromConfigView(cs, view, tls);
            if (discConfig == null) {
                view.getHostPorts("addr", DEFAULT_WEBSOCKET_PORT, (host, port) -> {
                });
                if (!view.has("addr")) {
                    throw new IllegalArgumentException("missing required key: addr");
                }
            }
            String user = view.getStr("username");
            String password = view.getStr("password");
            String token = view.getStr("token");
            // Basic auth needs both halves; reject either half alone with the same
            // message the egress QwpQueryClient uses, so a shared ws/wss string
            // fails identically on both sides.
            if ((user == null) != (password == null)) {
                throw new IllegalArgumentException("username and password must be provided together");
            }
            if (token != null && (user != null || password != null)) {
                throw new IllegalArgumentException("cannot use both token and username/password authentication");
            }
            String tlsVerify = view.getStr("tls_verify");
            String tlsRoots = view.getStr("tls_roots");
            String tlsRootsPassword = view.getStr("tls_roots_password");
            if (!tls && (tlsVerify != null || tlsRoots != null || tlsRootsPassword != null)) {
                throw new IllegalArgumentException("tls_verify/tls_roots/tls_roots_password require the wss:: schema");
            }
            if (tlsRoots == null && tlsRootsPassword != null) {
                throw new IllegalArgumentException("tls_roots_password requires tls_roots");
            }
            if (tlsRoots != null && "unsafe_off".equals(tlsVerify)) {
                throw new IllegalArgumentException(TLS_ROOTS_INSECURE_CONFIG_ERROR);
            }
            if (tlsRoots != null) {
                ConfigErrorText.checkSeparated("tls_roots", tlsRoots);
            }
            return discConfig;
        }

        /**
         * Fully validates a {@code ws}/{@code wss} connect string the same way
         * {@link #build()} does, but without connecting: it parses every value
         * through the real fluent setters and then runs {@link #configureDefaults}
         * and {@link #validateParameters}, exactly the prefix {@code build()} runs
         * before opening a socket. The {@code QuestDB} facade calls this so a
         * malformed ingest config fails at its {@code build()} time even when the
         * sender pool min is 0 and nothing connects. Ingress value keys are
         * registry-{@code STRING}, so only this real parse -- not the typed
         * {@link ConfigView} getters -- validates their values. Throws
         * {@link LineSenderException} on any malformed key or value.
         */
        static void validateWsConfigString(CharSequence configurationString) {
            validateWsConfigString(configurationString, true);
        }

        static void validateWsConfigString(CharSequence configurationString, boolean validateDiscoveryPem) {
            validateWsConfigString(configurationString, validateDiscoveryPem, true);
        }

        static void validateWsConfigString(
                CharSequence configurationString,
                boolean validateDiscoveryPem,
                boolean requireTokenProviderFactory
        ) {
            LineSenderBuilder builder = new LineSenderBuilder();
            builder.fromConfig(configurationString, null, validateDiscoveryPem, requireTokenProviderFactory);
            builder.configureDefaults();
            builder.validateParameters();
        }

        /**
         * Offline syntax, range, and cross-key validation of a {@code ws}/{@code wss} connect
         * string using the exact {@link #fromConfigWebSocket} and {@link #validateParameters}
         * rules, without touching the filesystem for discovery PEM files or requiring optional
         * {@code token_provider} SPI jars on the classpath.
         */
        public static void validateWsConfigSyntax(CharSequence configurationString) {
            validateWsConfigString(configurationString, false, false);
        }

        private static int wsInt(ConfigView view, StringSink v, String key) {
            v.clear();
            v.put(view.getStr(key));
            return parseIntValue(v, key);
        }

        private static SchemaMode parseSchemaModeValue(CharSequence value) {
            if (Chars.equalsIgnoreCase("auto", value)) {
                return SchemaMode.AUTO;
            }
            if (Chars.equalsIgnoreCase("strict", value)) {
                return SchemaMode.STRICT;
            }
            if (Chars.equalsIgnoreCase("off", value)) {
                return SchemaMode.OFF;
            }
            throw new LineSenderException("invalid schema_mode [value=").put(ConfigErrorText.value(value))
                    .put(", allowed-values=[auto, strict, off]]");
        }

        private static long wsLong(ConfigView view, StringSink v, String key) {
            v.clear();
            v.put(view.getStr(key));
            return parseLongValue(v, key);
        }

        private static long wsSize(ConfigView view, StringSink v, String key) {
            v.clear();
            v.put(view.getStr(key));
            return parseSizeValue(v, key);
        }

        /**
         * Snapshot of the WebSocket (QWP) config this builder applied, keyed by
         * connect-string key name. Drives the per-key "honored" guard test --
         * proves each ws/wss key read from a config string reaches the builder.
         */
        @TestOnly
        public java.util.Map<String, Object> wsConfigSnapshotForTest() {
            java.util.Map<String, Object> m = new java.util.HashMap<>();
            m.put("auto_flush_rows", autoFlushRows);
            m.put("auto_flush_bytes", autoFlushBytes);
            m.put("auto_flush_interval", autoFlushIntervalMillis);
            m.put("max_name_len", maxNameLength);
            m.put("transaction", transactional);
            m.put("request_durable_ack", DurableAckTiers.configValue(durableAckTiers));
            m.put("owned_by", ownedBy);
            m.put("sender_id", senderId);
            m.put("sf_dir", sfDir);
            m.put("sf_max_segment_bytes", sfMaxSegmentBytes);
            m.put("sf_max_total_bytes", sfMaxTotalBytes);
            m.put("sf_durability", sfDurability == null ? null : sfDurability.name());
            m.put("sf_append_deadline_millis", sfAppendDeadlineMillis);
            m.put("schema_mode", schemaMode == null ? null : schemaMode.name());
            m.put("schema_ttl_millis", schemaTtlMillis);
            m.put("schema_wait_millis", schemaWaitMillis);
            m.put("sf_sync_interval_millis", sfSyncIntervalMillis);
            m.put("close_flush_timeout_millis", closeFlushTimeoutMillis);
            m.put("durable_ack_keepalive_interval_millis", durableAckKeepaliveIntervalMillis);
            m.put("keepalive_interval_millis", keepaliveIntervalMillis);
            m.put("initial_connect_retry", initialConnectMode == null ? null : initialConnectMode.name());
            m.put("reconnect_max_duration_millis", reconnectMaxDurationMillis);
            m.put("reconnect_initial_backoff_millis", reconnectInitialBackoffMillis);
            m.put("reconnect_max_backoff_millis", reconnectMaxBackoffMillis);
            m.put("drain_orphans", drainOrphans);
            m.put("max_background_drainers", maxBackgroundDrainers);
            m.put("max_frame_rejections", maxFrameRejections);
            m.put("poison_min_escalation_window_millis", poisonMinEscalationWindowMillis);
            m.put("catch_up_cap_gap_min_escalation_window_millis", catchUpCapGapMinEscalationWindowMillis);
            m.put("symbol_dict_reset", symbolDictReset);
            m.put("symbol_dict_reset_threshold", symbolDictResetThreshold);
            m.put("symbol_dict_reset_max_wait_millis", symbolDictResetMaxWaitMillis);
            m.put("error_inbox_capacity", errorInboxCapacity);
            m.put("connection_listener_inbox_capacity", connectionListenerInboxCapacity);
            m.put("token", httpToken);
            m.put("auth_timeout_ms", authTimeoutMillis);
            m.put("connect_timeout", connectTimeoutMillis == PARAMETER_NOT_SET_EXPLICITLY ? 0 : connectTimeoutMillis);
            m.put("username", username);
            m.put("password", password);
            m.put("tls_verify", tlsValidationMode == null ? null : tlsValidationMode.name());
            m.put("tls_roots", trustStorePath);
            m.put("tls_roots_password", trustStorePassword == null ? null : new String(trustStorePassword));
            m.put("token_provider", tokenProviderSpec == null ? null : tokenProviderSpec.name());
            m.put("azure_resource", tokenProviderSpec == null ? null
                    : tokenProviderSpec.params().get(TokenProviderSpec.KEY_AZURE_RESOURCE));
            m.put("azure_client_id", tokenProviderSpec == null ? null
                    : tokenProviderSpec.params().get(TokenProviderSpec.KEY_AZURE_CLIENT_ID));
            m.put("azure_credential", tokenProviderSpec == null ? null
                    : tokenProviderSpec.params().get(TokenProviderSpec.KEY_AZURE_CREDENTIAL));
            m.put("discovery", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryAddrs());
            m.put("discovery_cluster", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryCluster());
            m.put("discovery_authority", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryAuthority());
            m.put("discovery_tls_roots", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryTlsRoots());
            m.put("discovery_tls_cert", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryTlsCert());
            m.put("discovery_tls_key", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryTlsKey());
            m.put("discovery_identity", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryIdentity());
            m.put("discovery_stale_after_ms", managedDiscoveryConnectConfig == null ? null : managedDiscoveryConnectConfig.discoveryStaleAfterMs());
            return m;
        }

        /**
         * Use HTTP protocol as transport.
         * <br>
         * Configures the Sender to use the HTTP protocol.
         */
        private void http() {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("protocol was already configured ")
                        .put("[protocol=").put(protocol).put("]");
            }
            protocol = PROTOCOL_HTTP;
        }

        private long resolveSfMaxSegmentBytes() {
            return sfMaxSegmentBytes == PARAMETER_NOT_SET_EXPLICITLY ? DEFAULT_SEGMENT_BYTES : sfMaxSegmentBytes;
        }

        // The default cap depends on the backing: RAM (memory mode) is tight by
        // default; disk (SF mode) is cheap, so its default is generous enough
        // that normal traffic never hits it.
        private long resolveSfMaxTotalBytes() {
            if (sfMaxTotalBytes != PARAMETER_NOT_SET_EXPLICITLY) {
                return sfMaxTotalBytes;
            }
            long defaultMaxTotal = sfDir == null ? DEFAULT_MAX_BYTES_MEMORY : DEFAULT_MAX_BYTES_SF;
            return Math.max(defaultMaxTotal, resolveSfMaxSegmentBytes() * 2);
        }

        private void tcp() {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("protocol was already configured ")
                        .put("[protocol=").put(protocol).put("]");
            }
            protocol = PROTOCOL_TCP;
        }

        private void udp() {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("protocol was already configured ")
                        .put("[protocol=").put(protocol).put("]");
            }
            protocol = PROTOCOL_UDP;
        }

        private void validateParameters() {
            if (managedDiscoveryConnectConfig == null && (managedDatabaseId != null || managedStorageNamespace != null)) {
                throw new LineSenderException("managedDatabaseId and managedStorageNamespace work only with managedDiscovery(connectString);"
                        + " with your own ManagedDiscoveryClient, set the expected values on that client");
            }
            if (managedDiscoveryClient != null || managedDiscoveryConnectConfig != null) {
                if (managedDiscoveryClient != null && managedDiscoveryConnectConfig != null) {
                    throw new LineSenderException("cannot combine managedDiscovery(connectString) with managedDiscovery(ManagedDiscoveryClient)");
                }
                if (protocol != PROTOCOL_WEBSOCKET) {
                    throw new LineSenderException("managedDiscovery is only supported for WebSocket transport");
                }
                if (hosts.size() > 0 || ports.size() > 0) {
                    throw new LineSenderException("managedDiscovery cannot be combined with static server addresses/ports");
                }
                if (!tlsEnabled) {
                    throw new LineSenderException("managedDiscovery requires TLS");
                }
                if (tlsValidationMode == TlsValidationMode.INSECURE) {
                    throw new LineSenderException(
                            "managedDiscovery requires verified TLS certificates (disableCertificateValidation / tls_verify=unsafe_off is forbidden)");
                }
                if ((durableAckTiersExplicitlySet || durableAckTiers != DurableAckTiers.NONE)
                        && durableAckTiers != (DurableAckTiers.REPLICATED | DurableAckTiers.LEGACY_TRUE)) {
                    throw new LineSenderException(
                            "managed QWP requires replicated STATUS_DURABLE_ACK (request_durable_ack=on); local-only or disabled mode is forbidden");
                }
            } else if (hosts.size() == 0) {
                throw new LineSenderException("questdb server address not set");
            }
            if (hosts.size() != ports.size()) {
                throw new LineSenderException("mismatch between number of hosts and number of ports");
            }
            for (int i = 0, n = hosts.size(); i < n; i++) {
                String host = hosts.get(i);
                int port = ports.getQuick(i);
                for (int j = i + 1; j < n; j++) {
                    if (ports.getQuick(j) == port && Chars.equals(host, hosts.get(j))) {
                        throw new LineSenderException("duplicated addresses are not allowed [address=")
                                .put(host).put(':').put(port).put("]");
                    }
                }
            }
            if (!tlsEnabled && trustStorePath != null) {
                throw new LineSenderException("custom trust store configured, but TLS was not enabled ")
                        .put("[path=").put(LineSenderBuilder.this.trustStorePath).put("]");
            }
            if (!tlsEnabled && tlsValidationMode != TlsValidationMode.DEFAULT) {
                throw new LineSenderException("TLS validation disabled, but TLS was not enabled");
            }
            if (trustStorePath != null && tlsValidationMode == TlsValidationMode.INSECURE) {
                throw new LineSenderException("custom trust store cannot be combined with disabled TLS validation");
            }
            if (keyId != null && bufferCapacity < MIN_BUFFER_SIZE) {
                throw new LineSenderException("Requested buffer too small ")
                        .put("[minimalCapacity=").put(MIN_BUFFER_SIZE)
                        .put(", requestedCapacity=").put(bufferCapacity)
                        .put("]");
            }
            if (durableAckTiers != DurableAckTiers.NONE && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("request_durable_ack is only supported for WebSocket transport");
            }
            if (ownedBy != null && protocol != PROTOCOL_WEBSOCKET) {
                throw new LineSenderException("owned_by is only supported for WebSocket transport");
            }
            if (protocol == PROTOCOL_HTTP) {
                if (httpClientConfiguration.getMaximumRequestBufferSize() < httpClientConfiguration.getInitialRequestBufferSize()) {
                    throw new LineSenderException("maximum buffer capacity cannot be less than initial buffer capacity ")
                            .put("[maximumBufferCapacity=").put(httpClientConfiguration.getMaximumRequestBufferSize())
                            .put(", initialBufferCapacity=").put(httpClientConfiguration.getInitialRequestBufferSize())
                            .put("]");
                }
                if (privateKey != null) {
                    throw new LineSenderException("plain old token authentication is not supported for HTTP protocol. Did you mean to use HTTP token authentication?");
                }
            } else if (protocol == PROTOCOL_TCP) {
                if (username != null || password != null) {
                    throw new LineSenderException("username/password authentication is not supported for TCP protocol");
                }
                if (httpPath != null) {
                    throw new LineSenderException("HTTP path is not supported for TCP protocol");
                }
                if (httpSettingsPath != null) {
                    throw new LineSenderException("HTTP settings path is not supported for TCP protocol");
                }
                if (autoFlushRows == AUTO_FLUSH_DISABLED) {
                    throw new LineSenderException("disabling auto-flush is not supported for TCP protocol");
                } else if (autoFlushRows != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("auto flush rows is not supported for TCP protocol");
                }
                if (httpToken != null) {
                    throw new LineSenderException("HTTP token authentication is not supported for TCP protocol");
                }
                if (httpTokenProvider != null) {
                    throw new LineSenderException("HTTP token provider authentication is not supported for TCP protocol");
                }
                if (retryTimeoutMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("retrying is not supported for TCP protocol");
                }
                if (httpTimeout != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("HTTP timeout is not supported for TCP protocol");
                }
                if (minRequestThroughput != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("minimum request throughput is not supported for TCP protocol");
                }
                if (maximumBufferCapacity != bufferCapacity) {
                    throw new LineSenderException("maximum buffer capacity must be the same as initial buffer capacity for TCP protocol")
                            .put("[maximumBufferCapacity=").put(maximumBufferCapacity)
                            .put(", initialBufferCapacity=").put(bufferCapacity)
                            .put("]");
                }
                if (autoFlushIntervalMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("auto flush interval is not supported for TCP protocol");
                }
            } else if (protocol == PROTOCOL_UDP) {
                if (privateKey != null) {
                    throw new LineSenderException("authentication is not supported for UDP transport");
                }
                if (httpToken != null) {
                    throw new LineSenderException("HTTP token authentication is not supported for UDP transport");
                }
                if (httpTokenProvider != null) {
                    throw new LineSenderException("HTTP token provider authentication is not supported for UDP transport");
                }
                if (username != null || password != null) {
                    throw new LineSenderException("username/password authentication is not supported for UDP transport");
                }
                if (tlsEnabled) {
                    throw new LineSenderException("TLS is not supported for UDP transport");
                }
                if (retryTimeoutMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("retry timeout is not supported for UDP transport");
                }
                if (httpTimeout != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("HTTP timeout is not supported for UDP transport");
                }
                if (minRequestThroughput != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("minimum request throughput is not supported for UDP transport");
                }
                if (protocolVersion != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("protocol version is not supported for UDP transport");
                }
                if (httpPath != null) {
                    throw new LineSenderException("HTTP path is not supported for UDP transport");
                }
                if (httpSettingsPath != null) {
                    throw new LineSenderException("HTTP settings path is not supported for UDP transport");
                }
                if (maxBackoffMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("max backoff is not supported for UDP transport");
                }
                if (autoFlushRows != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("auto flush rows is not supported for UDP transport");
                }
                if (autoFlushIntervalMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("auto flush interval is not supported for UDP transport");
                }
                if (autoFlushBytes != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("auto flush bytes is not supported for UDP transport");
                }
            } else if (protocol == PROTOCOL_WEBSOCKET) {
                if (privateKey != null) {
                    throw new LineSenderException("TCP authentication is not supported for WebSocket protocol");
                }
                if (httpToken != null && (username != null || password != null)) {
                    throw new LineSenderException("cannot use both token and username/password authentication");
                }
                if (httpPath != null) {
                    throw new LineSenderException("HTTP path is not supported for WebSocket protocol");
                }
                if (httpSettingsPath != null) {
                    throw new LineSenderException("HTTP settings path is not supported for WebSocket protocol");
                }
                if (httpTimeout != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("HTTP timeout is not supported for WebSocket protocol");
                }
                if (retryTimeoutMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("retry timeout is not supported for WebSocket protocol");
                }
                if (minRequestThroughput != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("minimum request throughput is not supported for WebSocket protocol");
                }
                if (maxBackoffMillis != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("max backoff is not supported for WebSocket protocol");
                }
                if (protocolVersion != PARAMETER_NOT_SET_EXPLICITLY) {
                    throw new LineSenderException("protocol version is not supported for WebSocket protocol");
                }
                if (autoFlushDisabled) {
                    throw new LineSenderException("disabling auto-flush is not supported for WebSocket protocol");
                }
                if ((sfDurability == SfDurability.FLUSH || sfDurability == SfDurability.APPEND)) {
                    throw new LineSenderException(
                            "sf_durability=" + sfDurability.name().toLowerCase()
                                    + " is not yet supported (use sf_durability=memory or periodic)");
                }
                if (sfDurability == SfDurability.PERIODIC && sfDir == null) {
                    throw new LineSenderException("sf_durability=periodic requires sf_dir");
                }
                if (sfSyncIntervalMillis != PARAMETER_NOT_SET_EXPLICITLY
                        && sfDurability != SfDurability.PERIODIC) {
                    throw new LineSenderException(
                            "sf_sync_interval_millis requires sf_durability=periodic");
                }
            } else {
                throw new LineSenderException("unsupported protocol ")
                        .put("[protocol=").put(protocol).put("]");
            }
        }

        private void websocket() {
            if (protocol != PARAMETER_NOT_SET_EXPLICITLY) {
                throw new LineSenderException("protocol was already configured ")
                        .put("[protocol=").put(protocol).put("]");
            }
            protocol = PROTOCOL_WEBSOCKET;
        }

        public class AdvancedTlsSettings {
            /**
             * Configure a PEM file containing one or more custom root certificates.
             * This is only needed when using {@link #enableTls()} and the default
             * trust store does not contain the certificate chain used by a server.
             * Most users should not need it.
             * <br>
             * The path can be on the local filesystem, or it can use the
             * {@code classpath:} prefix.
             *
             * @param pemRootsPath a path to a PEM certificate file or bundle
             * @return an instance of LineSenderBuilder for further configuration
             */
            public LineSenderBuilder customTrustStore(String pemRootsPath) {
                return setCustomTrustStore(pemRootsPath, null);
            }

            /**
             * Configure a password-protected JKS or PKCS#12 trust store. This is
             * only needed when using {@link #enableTls()} and the default trust
             * store does not contain the certificate chain used by a server.
             * Most users should not need it.
             * <br>
             * The path can be on the local filesystem, or it can use the
             * {@code classpath:} prefix.
             *
             * @param trustStorePath     a path to a trust store.
             * @param trustStorePassword the trust store password
             * @return an instance of LineSenderBuilder for further configuration
             */
            public LineSenderBuilder customTrustStore(String trustStorePath, char[] trustStorePassword) {
                if (trustStorePassword == null) {
                    throw new LineSenderException("trust store password cannot be null");
                }
                return setCustomTrustStore(trustStorePath, trustStorePassword);
            }

            private LineSenderBuilder setCustomTrustStore(String trustStorePath, char[] trustStorePassword) {
                if (LineSenderBuilder.this.trustStorePath != null) {
                    throw new LineSenderException("custom trust store was already configured ")
                            .put("[path=").put(LineSenderBuilder.this.trustStorePath).put("]");
                }
                if (Chars.isBlank(trustStorePath)) {
                    throw new LineSenderException("trust store path cannot be empty nor null");
                }
                if (tlsValidationMode == TlsValidationMode.INSECURE) {
                    throw new LineSenderException("custom trust store cannot be configured when TLS validation is disabled");
                }

                LineSenderBuilder.this.trustStorePath = trustStorePath;
                LineSenderBuilder.this.trustStorePassword = trustStorePassword;
                return LineSenderBuilder.this;
            }

            /**
             * This server certification validation altogether.
             * This is suitable when testing self-signed certificate. It's inherently insecure and should
             * never be used in a production.
             * <br>
             * If you cannot use a certificate in the default trust store then
             * you should prefer {@link #customTrustStore(String)} or
             * {@link #customTrustStore(String, char[])} over disabling validation.
             *
             * @return an instance of LineSenderBuilder for further configuration
             */
            public LineSenderBuilder disableCertificateValidation() {
                if (LineSenderBuilder.this.trustStorePath != null) {
                    throw new LineSenderException("TLS validation cannot be disabled when a custom trust store is configured");
                }
                LineSenderBuilder.this.tlsValidationMode = TlsValidationMode.INSECURE;
                return LineSenderBuilder.this;
            }

        }

        /**
         * Auxiliary class to configure client authentication.
         * If you have an instance of {@link PrivateKey} then you can pass it directly.
         * Alternative a private key encoded as a string token can be used too.
         */
        public class AuthBuilder {

            /**
             * Authenticate by using a token.
             *
             * @param token authentication token
             * @return an instance of LineSenderBuilder for further configuration
             */
            public LineSenderBuilder authToken(String token) {
                if (Chars.isBlank(token)) {
                    throw new LineSenderException("token cannot be empty nor null");
                }
                try {
                    LineSenderBuilder.this.privateKey = AuthUtils.toPrivateKey(token);
                } catch (IllegalArgumentException e) {
                    throw new LineSenderException("could not import token", e);
                }
                LineSenderBuilder.this.shouldDestroyPrivKey = true;
                return LineSenderBuilder.this;
            }

            /**
             * Authenticate by using a {@link PrivateKey} directly.
             *
             * @param privateKey authentication private key
             * @return an instance of LineSenderBuilder for further configuration
             */
            public LineSenderBuilder privateKey(PrivateKey privateKey) {
                LineSenderBuilder.this.privateKey = privateKey;
                return LineSenderBuilder.this;
            }
        }
    }
}
