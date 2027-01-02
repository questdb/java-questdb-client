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

package io.questdb.client.cutlass.qwp.client;

import io.questdb.client.ClientTlsConfiguration;
import io.questdb.client.ConnectionHealth;
import io.questdb.client.HttpTokenProvider;
import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionEvent;
import io.questdb.client.SenderConnectionListener;
import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.SenderProgressHandler;
import io.questdb.client.cairo.TableUtils;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketClientFactory;
import io.questdb.client.cutlass.http.client.WebSocketUpgradeException;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.line.array.DoubleArray;
import io.questdb.client.cutlass.line.array.LongArray;
import io.questdb.client.cutlass.qwp.client.sf.cursor.AckWaiters;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainer;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerListener;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerPool;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendCounters;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorWebSocketSendLoop;
import io.questdb.client.cutlass.qwp.client.sf.cursor.DefaultSenderConnectionListener;
import io.questdb.client.cutlass.qwp.client.sf.cursor.DefaultSenderErrorHandler;
import io.questdb.client.cutlass.qwp.client.sf.cursor.DefaultSenderProgressHandler;
import io.questdb.client.cutlass.qwp.client.sf.cursor.MmapSegment;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaResponse;
import io.questdb.client.cutlass.qwp.client.sf.cursor.PersistedSymbolDict;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SenderConnectionDispatcher;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SenderErrorDispatcher;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SenderProgressDispatcher;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SlotLock;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SlotLockContentionException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.UnreplayableSlotException;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.client.std.CharSequenceObjHashMap;
import io.questdb.client.std.Chars;
import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.client.std.IntList;
import io.questdb.client.std.Misc;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.ObjList;
import io.questdb.client.std.QuietCloseable;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.bytes.DirectByteSlice;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * QWP v1 WebSocket client sender for streaming data to QuestDB.
 * <p>
 * This sender uses a double-buffering scheme with asynchronous I/O for high throughput:
 * <ul>
 *   <li>User thread writes rows to the active microbatch buffer</li>
 *   <li>When buffer is full (row count, byte size, or age), it's sealed and enqueued</li>
 *   <li>A dedicated I/O thread sends batches asynchronously</li>
 *   <li>Double-buffering ensures one buffer is always available for writing</li>
 * </ul>
 * <p>
 * Configuration options:
 * <ul>
 *   <li>{@code autoFlushRows} - Maximum rows per batch (default: 1000)</li>
 *   <li>{@code autoFlushBytes} - Maximum bytes per batch (default: disabled)</li>
 *   <li>{@code autoFlushIntervalNanos} - Maximum age before auto-flush (default: 100ms)</li>
 * </ul>
 * <p>
 * Example usage:
 * <pre>
 * try (QwpWebSocketSender sender = QwpWebSocketSender.connect("localhost", 9000)) {
 *     for (int i = 0; i &lt; 100_000; i++) {
 *         sender.table("metrics")
 *               .symbol("host", "server-" + (i % 10))
 *               .doubleColumn("cpu", Math.random() * 100)
 *               .atNow();
 *         // Rows are batched and sent asynchronously!
 *     }
 *     // flush() waits for all pending batches to be sent
 *     sender.flush();
 * }
 * </pre>
 * <p>
 * Failure handling: after this sender has established a WebSocket connection,
 * any WebSocket send failure, receive failure, ACK timeout, server error ACK,
 * invalid ACK, or server close is terminal for this sender instance. The first
 * such failure is retained and subsequent public operations rethrow the same
 * {@link LineSenderException}. {@link #reset()} only discards buffered row data;
 * it does not recover a terminal WebSocket failure. To resume sending after a
 * terminal WebSocket failure, close this sender and create a new instance.
 * <p>
 * Initial connection failures are not retained as terminal sender state; a later
 * operation may try to connect again.
 */
public class QwpWebSocketSender implements Sender {

    /**
     * {@code autoFlushBytes} value that sizes the byte trigger from the frames the
     * connection can carry: 90% of the smaller of the server's advertised
     * {@code X-QWP-Max-Batch-Size} and the store-and-forward segment. It is the
     * builder default, so a batch never grows past what one frame can hold.
     */
    public static final int AUTO_FLUSH_BYTES_AUTO = -1;
    public static final long DEFAULT_AUTH_TIMEOUT_MS = 15_000L;
    // Soft per-batch byte budget. Trips a flush when raw column-buffer bytes
    // cross the threshold, well before the server's 16 MB wire cap. Wide-row
    // senders need this trigger (not autoFlushRows alone) to avoid producing
    // a batch the server will reject with STATUS_PARSE_ERROR.
    public static final int DEFAULT_AUTO_FLUSH_BYTES = 8 * 1024 * 1024;
    public static final long DEFAULT_AUTO_FLUSH_INTERVAL_NANOS = 100_000_000L; // 100ms
    public static final int DEFAULT_AUTO_FLUSH_ROWS = 1_000;
    // Finite fallback (ms) for BACKGROUND (drainer) TCP connects when the
    // user left connect_timeout unset. See effectiveConnectTimeoutMs.
    public static final int DEFAULT_BACKGROUND_CONNECT_TIMEOUT_MS = 15_000;
    // Default for schema_ttl_millis: longest a batch converts against a cached
    // table schema the server has not confirmed, while the wire is up; see
    // QwpSchemaFreshness.
    public static final long DEFAULT_SCHEMA_TTL_MILLIS = 1_000L;
    // Upper bound for a row's first setter to wait on the initial handshake
    // and a schema DESCRIBE round trip. A lookup on a caught-up wire takes
    // milliseconds; this bounds a dead, slow, or still-connecting link.
    public static final long DEFAULT_SCHEMA_WAIT_MILLIS = 30_000L;
    // Default for symbol_dict_reset -- periodic symbol-dictionary recycling is
    // on by default so a long-lived sender's dictionary does not grow without
    // bound. The recycle runs at a table() call that finds the backlog
    // acknowledged; DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS bounds how long
    // an armed recycle may wait for that instant before one table() call
    // pauses to drain the backlog itself (see Sender#resetSymbolDictionary()).
    public static final boolean DEFAULT_SYMBOL_DICT_RESET_ENABLED = true;
    // Default for symbol_dict_reset_max_wait_millis: 2 s. Once a recycle has
    // been armed that long without a table() call finding the backlog already
    // drained, the next table() call that finds the I/O loop holding a live
    // connection blocks the producing thread for up to that long waiting for
    // the backlog to drain, then recycles; a table() call made while the loop
    // is reconnecting skips the wait and leaves the recycle armed. A producer
    // that keeps a few frames in flight at every row start (a continuous
    // stream) never exposes a drained instant on its own; on a healthy link
    // the pause is one ack round trip, since the paused producer stops
    // refilling the ring. On timeout the call gives up (still armed, retried
    // only at a later drained table() call): the wait runs at most once per
    // armed window, so a drop costs the producer at most one bounded pause. Kept
    // well below QuestDBBuilder.DEFAULT_ACQUIRE_TIMEOUT_MILLIS (5 s): a
    // pooled sender inherits an armed recycle at give-back, and a borrower
    // paying this wait while holding its lease must release before other
    // threads' acquire attempts expire. 0 disables the wait entirely
    // (opportunistic-only).
    public static final long DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS = 2_000L;
    // Default for symbol_dict_reset_threshold: distinct-symbol count that
    // triggers a recycle once symbol_dict_reset is on.
    public static final int DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS = 100_000;
    // Largest bare commit frame: the header and an empty symbol-dictionary delta,
    // whose start id takes at most five varint bytes and whose count one. The
    // rollback control frame is the header alone. A transaction=on transaction keeps
    // room for one such frame in the client buffer, so the frame that ends it never
    // waits for the buffer to drain.
    private static final int COMMIT_FRAME_MAX_BYTES = QwpConstants.HEADER_SIZE + 6;
    private static final int DEFAULT_BUFFER_SIZE = 8192;
    private static final int DEFAULT_MICROBATCH_BUFFER_SIZE = 1024 * 1024; // 1MB
    // Frames of at most the frame cap that a strict transaction keeps room for in
    // the client buffer, so the commit that ends it can always be published.
    private static final int STRICT_COMMIT_RESERVE_FRAMES = 3;
    // Frame cap the byte trigger assumes when the server does not advertise
    // X-QWP-Max-Batch-Size: the server's default 2 MiB recv buffer minus the
    // worst-case WebSocket frame header, the same value such a server would have
    // advertised. Sizes only the soft trigger, never the hard per-frame guard, so an
    // older server with a larger buffer still accepts every frame it used to.
    private static final int FALLBACK_SERVER_MAX_BATCH_SIZE = 2 * 1024 * 1024 - 14;
    private static final Logger LOG = LoggerFactory.getLogger(QwpWebSocketSender.class);
    private static final int MAX_TABLE_NAME_LENGTH = 127;
    // sf-client.md section 4.4 floor: drop-oldest under bursts needs a wide
    // enough window to preserve the trailing category distribution.
    private static final int MIN_ERROR_INBOX_CAPACITY = 16;
    // Upper bound on how long recycleForDictReset step 3 waits for a DEFERRED
    // engine close (SF worker wedged in a syscall past SegmentManager's
    // bounded join) to release the slot flock before giving up; the recycle
    // then stays pending and the next send probes the close again. Sized well
    // past any transient disk/NFS stall the deferred-close machinery exists
    // to survive.
    private static final long RECYCLE_DEFERRED_CLOSE_MAX_WAIT_MILLIS = 30_000L;
    // Minimum interval between rejection-triggered schema re-checks and minimum
    // deferral after a failed lookup, independent of a longer schema_ttl_millis.
    private static final long SCHEMA_RECHECK_MIN_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(1_000L);
    private static final String SPELLINGS_COUNT_TOGETHER = " Rows sent under names that differ only in letter case "
            + "count together: the server counts them as one table.";
    // Sentinel for an unresolved table/batch contract. Referencing QwpSchemaBinding.class
    // loads QwpSchemaBinding eagerly so C2 inlines bindingForEffectiveWrite() on legacy
    // connections instead of bailing out on an unloaded return type.
    private static final Object UNRESOLVED_SCHEMA_BINDING = QwpSchemaBinding.class;
    private static final String WRITE_PATH = "/write/v4";
    // Yields the Authorization header value presented on each WebSocket upgrade. A constant for a
    // fixed token or Basic credential; for an httpTokenProvider it pulls a freshly refreshed token,
    // so the initial connect and every reconnect re-handshake carry the current token. May be null
    // when no auth is configured. Evaluated once per (re)connect round in buildAndConnect, before the
    // endpoint walk (not once per endpoint), and once more after a refreshable 401; a throwing provider is
    // wrapped as QwpCredentialUnavailableException: the OFF initial connect fails fast with the provider's own
    // exception, the SYNC one too unless the failure is retryable (then it retries within the reconnect
    // budget), while the running background drainer treats it as a transient outage and retries it
    // indefinitely (never bounded by the reconnect budget, never terminal) per store-and-forward Invariant B.
    private final Supplier<String> authorizationHeaderSupplier;
    private final int autoFlushBytes;
    private final long autoFlushIntervalNanos;
    // Auto-flush configuration
    private final int autoFlushRows;
    private final MicrobatchBuffer buffer1;
    private final AtomicReference<LineSenderException> connectionError = new AtomicReference<>();
    private final Decimal256 currentDecimal256 = new Decimal256();
    // Encoder for QWP v1 messages
    private final QwpWebSocketEncoder encoder;
    private final List<Endpoint> endpoints;
    // Global symbol dictionary for delta encoding
    // Not final: seedGlobalDictionaryFromPersisted replaces it with a pre-sized instance
    // before anything can observe the original. Nothing retains a reference -- the encoder
    // and the persisted dictionary both take it as a per-call parameter -- and the swap
    // happens during construction, before the producer or the I/O thread exist.
    private GlobalSymbolDictionary globalSymbolDictionary;
    // Serializes FOREGROUND connect walks only (see buildAndConnect): the
    // shared-round state in hostTracker (pickNext/beginRound/attempted
    // bits), roundSeq, roundConnectAttemptSeq, and the foreground lifecycle
    // commits (currentEndpointIdx, hasEverConnected, cap-derived sizing)
    // all have exactly one writer -- the foreground walk -- and foreground
    // walks cannot overlap by construction (the I/O loop is single-threaded
    // and the user-thread initial connect completes before the loop
    // starts); the lock is cheap insurance for that invariant. Background
    // (drainer) walks take NO lock at all: they walk a private
    // QwpHostHealthTracker.RoundCursor and record health-only results, so
    // no network I/O ever runs under a sender-wide lock for background
    // work, and neither the foreground's reconnect nor close() can queue
    // behind a drainer's endpoint walk.
    private final ReentrantLock connectWalkLock = new ReentrantLock();
    // Serializes foreground post-upgrade strict-server validation + transaction-limit
    // publication in connectWalk() with setStrictTransactional()/setTransactional(false),
    // without ever being held across network I/O.
    private final Object strictModeLock = new Object();
    // Connection health of the FOREGROUND connection (design/qwp-token-provider-spec.md, section 8.4): rounds and
    // upgrades from buildAndConnect, connection loss and terminal failure from the I/O loop, close from close().
    // Background drainer walks never report here.
    private final QwpConnectionHealthTracker healthTracker = new QwpConnectionHealthTracker();
    private final QwpHostHealthTracker hostTracker;
    // Per-table encoded body byte counts captured during flushPendingRows' combined
    // encode. flushPendingRowsSplit uses them both for preflight sizing and to walk
    // the staged body slices without encoding the batch a second time. Cleared and
    // repopulated on every flush; reused to stay zero-GC.
    // The non-empty tables of the batch currently being flushed, collected ONCE per
    // flush and then iterated by every pass. Each pass used to re-walk tableBuffers.keys()
    // and re-probe the hash map per table -- 3 probes per table on a plain flush and 5 on
    // a split, on the producer's thread. Reused across flushes to stay zero-GC. Held in
    // lockstep so index i names the same table in both, and in the same order as
    // splitFrameBodyBytes, which is what lets the split passes index them directly.
    private final ObjList<QwpTableBuffer> flushTableBuffers = new ObjList<>();
    private final ObjList<CharSequence> flushTableNames = new ObjList<>();
    // The tables that received a row since the last successful flush, in first-row
    // order, each listed once (QwpTableBuffer.isListedPending() guards the add).
    // collectNonEmptyTables() and discardPendingRows() walk this instead of every
    // table the sender has seen. Cleared, together with the flags, when a flush
    // succeeds or finds nothing to ship, or when discardPendingRows() discards the
    // batch, so a flush that throws before publishing leaves it for the retry.
    private final ObjList<QwpTableBuffer> pendingTables = new ObjList<>();
    private final IntList splitFrameBodyBytes = new IntList();
    private final CharSequenceObjHashMap<QwpTableBuffer> tableBuffers;
    // The first spelling of every table in tableBuffers, by the table name with every
    // char folded by Character.toLowerCase(), as the engine compares table names. The
    // server keys its writers the same way (QwpTudCache.tableKey()), so the names that
    // fold to one key are spellings of one table (QwpTableBuffer.getFirstSpelling()).
    // Producer thread only.
    private final CharSequenceObjHashMap<QwpTableBuffer> firstSpellings = new CharSequenceObjHashMap<>();
    // null means plain text (no TLS)
    private final ClientTlsConfiguration tlsConfig;
    private MicrobatchBuffer activeBuffer;
    // Cached contract for the current table/batch: null when resolved to legacy,
    // UNRESOLVED_SCHEMA_BINDING when unresolved, or the pinned QwpSchemaBinding.
    private Object activeSchemaBinding = UNRESOLVED_SCHEMA_BINDING;
    private long authTimeoutMs = DEFAULT_AUTH_TIMEOUT_MS;
    // Upper bound (ms) on each TCP connect attempt. 0 (default) falls back to
    // the OS connect timeout. Applied to every WebSocketClient before connect.
    private int connectTimeoutMs = 0;
    // Double-buffering for async I/O
    private MicrobatchBuffer buffer0;
    // Cached column references to avoid repeated hashmap lookups
    private QwpTableBuffer.ColumnBuffer cachedTimestampColumn;
    private QwpTableBuffer.ColumnBuffer cachedTimestampNanosColumn;
    // WebSocket client (zero-GC native implementation)
    private WebSocketClient client;
    // Test seam: when non-null, buildAndConnect obtains its per-attempt
    // client here instead of WebSocketClientFactory, so JVM-error cleanup
    // tests can observe close() on a client whose connect() throws Error.
    // Null in production; set reflectively by tests.
    @TestOnly
    private volatile java.util.function.Supplier<WebSocketClient> clientFactoryOverride;
    // Test-only lifecycle witness. drainOnClose() invokes and clears it after
    // confirming a real unacknowledged close target, immediately before waiting.
    private volatile Runnable closeDrainWaitingHook;
    // close() drain timeout in millis. Default applied at construction.
    // 0 or -1 means "fast close" (skip the drain); otherwise close blocks
    // up to this many millis for ackedFsn to catch up to publishedFsn.
    private volatile boolean closeCleanupComplete;
    private boolean closeCleanupStarted;
    private long closeFlushTimeoutMillis = 5_000L;
    private volatile boolean closed;
    // Test-only lifecycle witness. close() invokes and clears it strictly after
    // publishing closed=true and before starting any drain or teardown work.
    private volatile Runnable closeStartedHook;
    private boolean connected;
    private SenderConnectionDispatcher connectionDispatcher;
    // A connect-string token_provider's registry lease (TokenProviderRegistry), released when this sender
    // closes so the shared provider can linger and then stop. Null for any other credential.
    private volatile QuietCloseable credentialLease;
    // Async-delivery sink for SenderConnectionEvent notifications. Default
    // installed at construction; the builder hook can swap before connect()
    // runs, and post-connect setConnectionListener() propagates to the live
    // dispatcher.
    private SenderConnectionListener connectionListener = DefaultSenderConnectionListener.INSTANCE;
    private int connectionListenerInboxCapacity = SenderConnectionDispatcher.DEFAULT_CAPACITY;
    // Track max global symbol ID used in current batch (for delta calculation)
    private int currentBatchMaxSymbolId = -1;
    private volatile int currentEndpointIdx = -1;
    private QwpTableBuffer currentTableBuffer;
    // Tracks currentTableBuffer.getBufferedBytes() at the last point pendingBytes
    // was made consistent (end of sendRow(), or right after a table switch).
    // sendRow() advances pendingBytes by (now - snapshot) and re-snaps, which
    // keeps pendingBytes correct without re-walking every table per row.
    // The invariant holds because column setters and rollbackRow/cancelRow
    // only ever touch currentTableBuffer between the consistency points, and
    // table() bans switches while a row is in progress.
    private long currentTableBufferSnapshotBytes;
    private String currentTableName;
    // Cursor SF engine: the producer (user thread) writes encoded QWP frames
    // into the engine's mmap'd ring; the cursorSendLoop is the I/O thread
    // that walks the ring and sends frames. Both volatile since the recycle
    // started reassigning them (non-null -> null -> non-null on the producer
    // thread): the monitoring accessors (getAckedFsn, awaitAckedFsn, the
    // error-check paths) read them from a monitor thread, same reasoning as
    // symbolDictEpoch.
    private volatile CursorSendEngine cursorEngine;
    private volatile CursorWebSocketSendLoop cursorSendLoop;
    // Threads parked for ack progress; outlives the loops and engines a recycle swaps.
    private final AckWaiters ackWaiters = new AckWaiters();
    // Sender-lifetime observability counters (see CursorSendCounters). Every
    // loop generation and every attached engine adopts this instance before
    // use, so the getTotal* accessors survive a symbol-dictionary recycle
    // with no arithmetic at the swap. Final: the reference never moves, and
    // monitor threads read through the AtomicLongs.
    private final CursorSendCounters counters = new CursorSendCounters();
    private boolean deferCommit;
    // Test seam: runs once when awaitDeferredEngineClose() actually begins
    // parking (positive witness that the await engaged rather than
    // completing inline -- see SymbolDictRecycleDeferredCloseTest).
    private Runnable deferredCloseParkWitness;
    private volatile Runnable ackedFsnReadWitness;
    // True when the sender emits incremental (delta) symbol dictionaries: each
    // message carries only symbol ids not yet sent on the wire, rather than the
    // full dictionary from id 0. Enabled in memory-mode (a reconnect replays from
    // the in-process ring) and in file-mode store-and-forward when the per-slot
    // persisted dictionary opened. In both, the I/O thread re-registers the whole
    // dictionary via a catch-up frame before replaying, so a non-self-sufficient
    // delta frame never dangles an id on a fresh server. Falls back to full
    // self-sufficient frames only when the persisted dictionary is unavailable in
    // file-mode (recovery/orphan-drain would then have nothing to rebuild the
    // deltas from). Set in setCursorEngine.
    private boolean deltaDictEnabled;
    // User-supplied observer for background orphan-slot drainer events.
    // Volatile: written by setDrainerListener (any thread, before or after
    // startOrphanDrainers) and read at pool-creation time. Null -> drainers
    // run without a listener.
    private volatile BackgroundDrainerListener drainerListener;
    // Orphan-slot drainer pool. Non-null only when the builder requested
    // drain_orphans=true AND we have a slot path to scan against. Closed
    // alongside the cursor send loop in close().
    private BackgroundDrainerPool drainerPool;
    // Keepalive PING cadence used by the I/O loop while
    // request_durable_ack=on AND there are pending durable-ack
    // confirmations. Default mirrors the loop's spec value; 0 or negative
    // disables this PING (the idle keepalive PING is separate).
    private long durableAckKeepaliveIntervalMillis =
            CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS;
    // Idle keepalive PING cadence for the I/O loop; 0 or negative disables it.
    private long keepaliveIntervalMillis = CursorWebSocketSendLoop.DEFAULT_KEEPALIVE_INTERVAL_MILLIS;
    // Effective per-batch soft-flush threshold in raw column-buffer bytes.
    // Initially equals autoFlushBytes; lowered to fit under the server's
    // advertised X-QWP-Max-Batch-Size at handshake so the wire payload stays
    // under the server's cap even with encoding overhead. Volatile because the
    // I/O thread writes this inside buildAndConnect on every successful
    // FOREGROUND (re)connect -- background drainer connects never touch it --
    // while the producer thread reads it from sendRow without
    // holding the sender monitor.
    private volatile int effectiveAutoFlushBytes;
    // Installed by build() once connect() succeeds; null for a sender that
    // has never connected. See setEngineRebuildFactory.
    private EngineRebuildFactory engineRebuildFactory;
    private volatile SenderErrorDispatcher errorDispatcher;
    // Async-delivery sink for SenderError notifications. Default-constructed
    // here with the loud-not-silent default handler; a builder hook can swap
    // this before connect() runs.
    private SenderErrorHandler errorHandler = DefaultSenderErrorHandler.INSTANCE;
    private int errorInboxCapacity = SenderErrorDispatcher.DEFAULT_CAPACITY;
    private long firstPendingRowTimeNanos;
    // Clock for live send-backlog age detection (QwpSendBacklog), separate from
    // nanoClock so tests that advance schema-freshness time on a fast wire do
    // not simulate a stalled socket.
    private LongSupplier backlogNanoClock = System::nanoTime;
    // Clock for the auto-flush age check and schema-freshness tracking.
    // Test seam: setNanoClockForTesting swaps it to count or steer the reads.
    private LongSupplier nanoClock = System::nanoTime;
    // Additive offset applied to every user-visible FSN this sender reports
    // (flushAndGetSequence, awaitAckedFsn's target, getAckedFsn, drain's
    // watermark, and every FSN the I/O loop surfaces through the progress
    // and error dispatchers). Stays 0 until a later symbol-dict recycle
    // rebuilds the cursor engine and restarts its internal FSNs at 0 --
    // rollFsnEpochBaseForTesting (and its production counterpart in the
    // recycle path) advance it past every FSN already handed out, so the
    // external sequence stays strictly monotone across the internal reset.
    // Memory-only by design: a restart on the same slot starts at 0 while the
    // recovered ring keeps its raw numbering, so external FSNs are scoped to
    // the sender instance (documented on Sender.flushAndGetSequence).
    // Rule everywhere it is applied: external = fsnEpochBase + raw: raw
    // -1 (no-data) sentinels are never translated. Volatile because the
    // recycle rolls it while a monitor thread may be inside getAckedFsn /
    // awaitAckedFsn: a stale base paired with a fresh engine would report
    // an FSN dip to -1 (same reasoning as symbolDictEpoch).
    // Both accessors read the base BEFORE the engine on every pass (awaitAckedFsn
    // polls through getAckedFsn), so the recycle's engine=null -> base roll ->
    // engine=fresh write order can never pair the old engine with the new base.
    private volatile long fsnEpochBase = 0;
    // True while the ring holds an open FLAG_DEFER_COMMIT group: the last frame
    // published carried the flag, and no commit or rollback frame has closed the group
    // since. sealAndSwapBuffer() sets it from the flags of every frame it appends, the
    // one place frames reach the ring, so a run of frames that fails partway, such as a
    // split flush or dictionary chunks, leaves it exactly as far as the ring got.
    // Producer thread only.
    private boolean hasDeferredMessages;
    // Latched true the first time ensureConnected() completes. Once set,
    // every later ensureConnected() -- today only the recycle's step 7 and
    // its retry-on-next-send path -- takes the deferred (ASYNC-style)
    // branch regardless of initialConnectMode: the store-and-forward
    // contract scopes foreground connectivity errors to initialization
    // only, so post-initial (re)connects belong to the I/O loop's
    // indefinite retry (Invariant B), never to the producer thread.
    private boolean hasInitialConnectRun;
    // Sender-lifetime sticky OR of every rebuilt loop's own hasEverConnected:
    // once ANY loop instance owned by this sender has reached the server,
    // this stays true even after a symbol-dict recycle rebuilds the loop.
    // Latched in three places -- ensureConnected()'s tail on a successful
    // foreground (client != null) connect, recycleForDictReset()'s step 2
    // and resumeRecycleIfPending()'s CLOSE_LOOP arm, which both OR in the
    // outgoing loop's own hasEverConnected() after closing it (covers an
    // ASYNC-initial sender whose only connect ever happened on the I/O
    // thread, so this method never observed client != null).
    // ensureConnected() seeds it into the freshly built loop via
    // markEverConnected() before start(), so a post-recycle loop rebuild
    // does not reset CursorWebSocketSendLoop's own hasEverConnected back to
    // false -- which would wrongly re-arm its startup-terminal
    // classification (endpointPolicyFailureIsTerminal()) and misclassify
    // wasEverConnected() for the whole post-recycle outage window. Volatile:
    // wasEverConnected() is consulted from the error-dispatcher daemon.
    private volatile boolean hasLoopEverConnected;
    // retireCursorSendLoop() exports and startCursorSendLoop() imports this
    // cache across a symbol-dictionary recycle. Producer thread only.
    private final HashMap<String, QwpSchemaResponse> recycledSchemaCache = new HashMap<>();
    // Highest symbol ID seeded from an unretired recovered deferred tail, or -1
    // when none needs mirroring into the first CursorWebSocketSendLoop. Preserved
    // across a failed ensureConnected() start so retries build an identical mirror
    // directly from globalSymbolDictionary without touching the live ring, and
    // cleared once the loop starts (or on recycle). Producer thread only.
    private int recoveredTailMirrorMaxSymbolId = -1;
    // FSN of the last commit-bearing (non-FLAG_DEFER_COMMIT) frame this session
    // published, or -1 when none. Frames above it are deferred and uncommitted:
    // the server withholds their acks by design (their rows are rolled back on
    // any error, demote, or disconnect), so close-time drains must never wait
    // for them. Updated on every non-deferred publish; combined with the
    // engine's recovered boundary in drainOnClose.
    private long lastCommitBoundaryFsn = -1L;
    // Stickys true once any successful FOREGROUND connect has happened
    // (background drainer connects never set it). Drives the
    // CONNECTED-vs-RECONNECTED-vs-FAILED_OVER classification at the success
    // point in buildAndConnect.
    private boolean hasEverConnected;
    // OFF   → startup connect failure is immediately terminal (default).
    // SYNC  → startup connect retries with backoff on the user thread,
    //         bounded by reconnect_max_duration_millis; auth failures
    //         still terminal.
    // ASYNC → user thread does not connect at all. The I/O thread runs
    //         the reconnect loop in the background, indefinitely
    //         (Invariant B); endpoint-policy and transport failures stay
    //         contained in that loop and never reach the producer.
    private Sender.InitialConnectMode initialConnectMode = Sender.InitialConnectMode.OFF;
    private boolean ownsCursorEngine;
    // Whether close() may let the engine reclaim the parent-anchored LOGICAL slot lock.
    // False only while an outer frame holds it: Sender.build() acquires it for the whole
    // construct -> connect -> quarantine transition, and connect()'s own rollback closes
    // this sender from INSIDE that scope. A fresh slot is "fully drained" by definition
    // (publishedFsn < 0), so the default close(true) took the reclaim branch and unlinked
    // the very lock file build() was holding -- on POSIX that frees the pathname without
    // releasing the flock, so the next acquireLogical creates a SECOND inode and locks it.
    // build()'s own careful close(false) calls could not prevent it, because connect()
    // closed the engine first. NEVER reset back to true: the only writer is connect()'s
    // rollback, which always rethrows, so the sender carrying false is always discarded
    // and one that reaches the user still has true and retires the lock normally on a
    // later close(). A future path that clears this WITHOUT rethrowing must restore it,
    // or that sender's logical lock is never reclaimed.
    private boolean reclaimLogicalSlotLockOnClose = true;
    private long pendingBytes;
    // Set true by close() once the SF slot flock has been released (the normal
    // teardown path). Stays false if an I/O or manager worker did not stop and
    // cursorEngine retained the flock, so the owning pool MUST keep the slot
    // reserved rather than hand the still-locked dir to the next borrow
    // ("sf slot already in use"). May flip to true LATER via the getter's
    // re-probe of retainedEngine, once the deferred cleanup (manager-worker
    // exit path or delegated I/O-thread close) releases the flock — pools
    // re-probe retired slots to recover their capacity. volatile: written on
    // the closing thread, read by pool threads.
    private volatile boolean slotLockReleased;
    // Optional owning-pool notification, relayed after the engine confirms the
    // flock release and slotLockReleased is visible to pool re-probes.
    private volatile Runnable slotLockReleaseListener;
    // Engine whose close() could not complete during sender close() — its
    // cleanup is pending on a worker/I/O-thread exit path. isSlotLockReleased()
    // re-probes it so a late flock release becomes visible to the owning pool.
    // Set by close() and by a recycle whose deferred-close await ran out; null
    // while no engine is retained.
    private volatile CursorSendEngine retainedEngine;
    private int pendingRowCount;
    private SenderProgressDispatcher progressDispatcher;
    // Async-delivery sink for ack-watermark advances. Default no-op; a
    // setProgressHandler call before connect() swaps in a real handler.
    private SenderProgressHandler progressHandler = DefaultSenderProgressHandler.INSTANCE;
    // Poison-frame detector threshold forwarded to the cursor send loop and to
    // every background drainer (connect-string key max_frame_rejections).
    private int maxFrameRejections = CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS;
    // Minimum wall-clock dwell before poison escalation, forwarded alongside
    // maxFrameRejections (connect-string key poison_min_escalation_window_millis).
    private long poisonMinEscalationWindowMillis =
            CursorWebSocketSendLoop.DEFAULT_POISON_MIN_ESCALATION_WINDOW_MILLIS;
    // Minimum wall-clock dwell a symbol-dict catch-up cap gap must persist before an
    // orphan drainer may quarantine its slot (connect-string key
    // catch_up_cap_gap_min_escalation_window_millis). Foreground senders retry forever. See
    // CursorWebSocketSendLoop.DEFAULT_CATCHUP_CAP_GAP_MIN_ESCALATION_WINDOW_MILLIS.
    private long catchUpCapGapMinEscalationWindowMillis =
            CursorWebSocketSendLoop.DEFAULT_CATCHUP_CAP_GAP_MIN_ESCALATION_WINDOW_MILLIS;
    // Whether the producer periodically recycles (rebuilds) its symbol
    // dictionary once resetThresholdSymbols distinct symbols have been
    // registered, bounding unbounded dictionary growth on a long-lived sender
    // (connect-string key symbol_dict_reset).
    private boolean resetEnabled = DEFAULT_SYMBOL_DICT_RESET_ENABLED;
    // Bounded wait for a starved recycle: once a recycle has been armed
    // longer than this window without an opportunistic (idle) drain, the next
    // table() call blocks the calling thread for up to this many millis
    // waiting for the backlog to drain, then recycles; on timeout that call
    // gives up (still armed, retried opportunistically later) instead of
    // blocking further, and no second wait runs until a swap commits. 0
    // disables the wait: the recycle then only ever runs once a row-start
    // call (table()) finds the backlog already drained (connect-string key
    // symbol_dict_reset_max_wait_millis; default
    // DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS).
    private long resetMaxWaitMillis = DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS;
    // Distinct-symbol count that triggers a recycle once resetEnabled is on
    // (connect-string key symbol_dict_reset_threshold).
    private int resetThresholdSymbols = DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS;
    // Anti-thrash floor for the automatic reset. 0 until the
    // first swap; the effective re-arm bar is max(resetThresholdSymbols,
    // resetFloorSymbols). Each swap raises it to twice the dictionary size
    // at that swap, capped at half the protocol cap (1,000,000) so it can
    // never double into the hard stop. A static live set below that cap
    // stops re-arming after about log2(liveSet/threshold) swaps. A live set
    // at or above it re-arms every time the fresh dictionary refills to the
    // capped bar, exactly as a genuinely unbounded-cardinality producer
    // does. Never lowered -- a shrunken working set simply stops arming, and a
    // manual resetSymbolDictionary() swap bypasses the floor for its own swap
    // without lowering it (max() at the commit).
    private int resetFloorSymbols;
    // Wall-clock time (System.nanoTime()) at which resetArmed last flipped
    // false -> true. Recorded by armIfEligible so maybeBlockForStarvedReset's
    // opportunistic wait can measure how long the recycle has been armed
    // against resetMaxWaitMillis.
    private long armedSinceNanos;
    // Set by resetSymbolDictionary() (the public advisory API) and never
    // cleared by armIfEligible itself -- once a caller asks for a fresh epoch,
    // every later armIfEligible call keeps arming until the recycle actually
    // runs and consumes the request.
    private boolean manualResetRequested;
    // True once armIfEligible has determined a recycle should happen. Consumed
    // by the recycle trigger; set only from armIfEligible's two safe call
    // points (the tail of resetTableBuffersAfterFlush, and
    // resetSymbolDictionary() when no flush is in flight), never on the
    // per-symbol registration path. volatile: isResetArmed() is a documented
    // monitoring surface; a monitoring thread is its obvious reader.
    private volatile boolean resetArmed;
    // Cleared on the false -> true armed transition; maybeBlockForStarvedReset's
    // opportunistic-wait step sets it once it has waited out its window for
    // THIS arm cycle, so a subsequent forced-wait check does not re-wait.
    private boolean starvationWaitDoneThisArm;
    // Incremented once per completed starvation wait that timed out without
    // the backlog draining (maybeBlockForStarvedReset's deadline branch). 0
    // until the first such timeout. volatile: this is public API (see
    // getSymbolDictResetStarvationTimeouts()), and a monitoring thread is
    // its obvious reader.
    private volatile long symbolDictResetStarvationTimeouts;
    // External-scale FSN of the last frame proven durably acked by a recycle's
    // barrier, recorded at recycleForDictReset step 1 before any teardown.
    // -1 until the first recycle that had published anything. Lets the
    // monitoring accessors (getAckedFsn, and awaitAckedFsn, which polls
    // through it) keep reporting the durable watermark instead of collapsing
    // to -1 while cursorEngine is transiently null mid-swap or permanently
    // null after a failed recycle -- all pre-swap data really is acked, so
    // the watermark stays truthful. Volatile: those accessors are exactly the
    // surface a monitoring thread reads mid-swap, same reasoning as symbolDictEpoch.
    private volatile long lastRecycleDurableFsn = -1L;
    // Budget for recycleForDictReset's deferred-close await (see
    // RECYCLE_DEFERRED_CLOSE_MAX_WAIT_MILLIS); non-final only so tests can
    // shrink it to drive the timeout branch.
    private long recycleDeferredCloseMaxWaitMillis = RECYCLE_DEFERRED_CLOSE_MAX_WAIT_MILLIS;
    private long recycleDeferredCloseDeadlineNanos = Long.MIN_VALUE;
    // Set (once) by completeRecycleRebuild when a rebuilt engine recovered
    // UNACKED frames from the slot the outgoing close was supposed to have
    // emptied -- the one failure that proves the fully-drained close contract
    // was breached, so the producer's fresh dictionary and the slot's on-disk
    // state have provably diverged and this sender refuses further use.
    // checkRecycleFailure() rethrows a fresh LineSenderException wrapping this
    // cause on every later table()/flush-family call; close() still works
    // normally. Every other recycle failure is transient and resumable (see
    // recycleResume), never latched here.
    private volatile Throwable recycleFailure;
    // Resumable recycle: a transient failure mid-recycle no
    // longer latches the sender terminal. CLOSE_LOOP = step 2 failed, the
    // old loop is still dying and the old engine/dictionary are intact.
    // REBUILD = the old engine is closed (possibly still releasing its slot
    // flock); await/rebuild/commit are pending. resumeRecycleIfPending()
    // advances the state from the table() barrier and ensureConnected().
    private RecycleResume recycleResume = RecycleResume.NONE;
    // The closed-but-not-yet-released outgoing or recovered engine a REBUILD
    // resume still awaits; null once its deferred close completes.
    private CursorSendEngine recyclePendingOutgoing;
    // Raw last-published FSN of the outgoing epoch (step-1 snapshot),
    // consumed by the commit when a REBUILD resume completes.
    private long recyclePendingLastPublishedFsn = -1L;
    // The slot's parent-anchored logical lock, taken from the live engine's
    // slot directory and held by the recycle from before it tears the outgoing
    // stack down (step 0) until the rebuilt engine holds the slot's directory
    // flock -- across an abandoned CLOSE_LOOP or REBUILD too, so a colliding
    // build() keeps failing fast for the whole swap. Null in memory mode.
    // Released by releaseRecycleSlotLock() on commit, on the breach latch and
    // in close(); step 2 also gives back a lock its own call took when it
    // does not go on to the swap (the loop began a reconnect, or it latched
    // a terminal error while stopping).
    private SlotLock recycleSlotLock;
    // Latched by recycle step 0 when taking the slot's logical lock fails for
    // any reason other than contention -- typically a slot path with no
    // parent to anchor the lock in, or a parent that cannot hold .slot-locks.
    // Step 0 cannot tell those from a transient open failure, so the latch is
    // permanent either way. A disk-mode swap never runs without that lock, so
    // armIfEligible stops arming this sender.
    private boolean recycleSlotUnlockable;
    // Test seam: recycle step-7 fault injection. When set, runs (and is
    // expected to throw) inside ensureConnected()'s loop-construction try,
    // after cursorSendLoop is assigned but before start() -- exercising the
    // catch that closes and nulls the fresh loop, i.e. the failed-reconnect
    // state SymbolDictRecycleStep7FaultTest pins.
    private Runnable loopStartFault;
    // Test seam: runs between the CLOSE_LOOP resume's chunk publish and its
    // commit, so a commit-path failure is reachable deterministically.
    @TestOnly
    private volatile Runnable resumeCommitFaultForTesting;
    // Test seam: runs at the top of every publishDictionaryChunk() call, so a
    // mid-publish failure (a prefix of the chunks on the ring, the rest not)
    // is reachable deterministically.
    @TestOnly
    private volatile Runnable chunkPublishFaultForTesting;
    // Incremented once per completed symbol-dictionary recycle. 0 until the
    // first recycle commits. volatile: this is public API (see
    // getSymbolDictEpoch()), and a monitoring thread is its obvious reader.
    private volatile long symbolDictEpoch;
    private long reconnectInitialBackoffMillis =
            CursorWebSocketSendLoop.DEFAULT_RECONNECT_INITIAL_BACKOFF_MILLIS;
    private long reconnectMaxBackoffMillis =
            CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_BACKOFF_MILLIS;
    // Reconnect policy. Defaults match CursorWebSocketSendLoop's per-spec
    // values; Sender.build can override via the new connect overload.
    private long reconnectMaxDurationMillis =
            CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_DURATION_MILLIS;
    private int durableAckTiers;
    // Owner of the tables and columns this sender auto-creates, sent as X-QWP-Owned-By on every upgrade, or
    // null. Set once before the first connect, like durableAckTiers.
    private String ownedBy;
    // nanoClock reading taken before a flush publishes; see recordSchemaFramesAfterFlush().
    private long schemaFlushNanos;
    // Row-encoding contract when a schema is not obtainable; see
    // resolveSchemaForCurrentTable().
    private Sender.SchemaMode schemaMode = Sender.SchemaMode.AUTO;
    private long schemaTtlNanos = TimeUnit.MILLISECONDS.toNanos(DEFAULT_SCHEMA_TTL_MILLIS);
    private long schemaWaitMillis = DEFAULT_SCHEMA_WAIT_MILLIS;
    private final QwpSendBacklog sendBacklog = new QwpSendBacklog();
    // Monotonic per-attempt counter snapshotted onto every connection event
    // fired from buildAndConnect. Counts every FOREGROUND endpoint try --
    // successes and failures alike -- across this sender's lifetime.
    // Background (drainer) walks fire no events and do not advance it.
    private long roundConnectAttemptSeq;
    // Monotonic per-round counter incremented inside buildAndConnect on each
    // beginRound(true) call. roundSeq=1 is the first round; CONNECTED in the
    // first round indicates the initial connect.
    private long roundSeq;
    // Highest global symbol id the producer has baked into a frame so far, or -1.
    // Lifetime-monotonic in delta mode -- it is NOT reset on reconnect, because
    // the I/O thread re-registers the full dictionary via a catch-up frame before
    // replaying, so the producer's delta baseline stays valid across the wire
    // boundary. It restarts at -1 at the recycle's swap commit (fresh
    // dictionary). The CLOSE_LOOP resume re-registers [0..sentMaxSymbolId]
    // onto the ring and keeps it; if that publish fails part-way,
    // publishDictionaryChunks clamps it to the chunks that reached the ring
    // (-1 when none did), so it always equals the ringed coverage -- the
    // invariant reclaimUnsentSymbolIds' floor relies on. Used only when
    // deltaDictEnabled; ignored in full-dict mode.
    private int sentMaxSymbolId = -1;
    // When true, auto-flush sends messages with FLAG_DEFER_COMMIT and only
    // explicit flush() triggers the server-side commit. Enables accumulating
    // arbitrarily large datasets that exceed the server's recv buffer.
    private boolean transactional;
    // Server-advertised hard cap on QWP ingest payload bytes, captured from
    // X-QWP-Max-Batch-Size on each successful FOREGROUND handshake (a
    // background drainer's endpoint cap is irrelevant to the producer's wire). 0 when the server
    // did not advertise the header (older builds); the sender then falls back
    // to its locally configured budget. Volatile because buildAndConnect can
    // refresh this from the cursor I/O thread on a mid-stream reconnect while
    // sendRow reads it on the producer thread with no synchronization.
    private volatile int serverMaxBatchSize;
    // Byte length of the symbol-dictionary entries the pending batch introduced:
    // the rows reference these ids, so the batch's next frame must carry the
    // entries too. Counted toward the byte trigger alongside pendingBytes. Reset
    // with pendingBytes.
    private long pendingSymbolDictBytes;
    // Server's per-table cap on rows a deferred-commit group may hold before it
    // commits them on its own (X-QWP-Max-Uncommitted-Rows), 0 when not advertised.
    // Captured on each FOREGROUND handshake, like serverMaxBatchSize.
    private volatile long serverMaxUncommittedRows;
    // True when the server of the last FOREGROUND handshake did not advertise
    // X-QWP-Max-Uncommitted-Rows (and therefore predates FLAG_STRICT); false
    // before the first handshake, while the sender cannot know. Guards late
    // calls to setStrictTransactional(true) on an already-connected sender.
    // Updated under strictModeLock alongside the foreground strict check.
    private volatile boolean isServerStrictUnsupported;
    // True when the server of the last FOREGROUND handshake did not confirm
    // X-QWP-Rollback; false before the first handshake, while the sender cannot know.
    // Only reset() of a transaction=on transaction reads it: on a server known to lack
    // rollback it keeps the rows already sent, as before rollback existed. Captured on
    // each FOREGROUND handshake, like serverRollbackEnabled.
    private volatile boolean isServerRollbackDeclined;
    // True when the server of the last FOREGROUND handshake confirmed X-QWP-Rollback.
    // close() reads it to roll a strict transaction back on the server; every other
    // discard publishes the rollback frame regardless, and the I/O loop decides per
    // connection whether it goes out. Captured on each FOREGROUND handshake.
    private volatile boolean serverRollbackEnabled;
    // Strict transactional mode (transaction=strict, or a sender with no auto-flush
    // trigger): implies transactional, never lets an open transaction commit in
    // parts, and close() discards instead of committing. Volatile because
    // connectWalk reads it on the I/O thread during reconnects. See
    // setStrictTransactional.
    private volatile boolean strictTransactional;
    // True when strict mode was requested explicitly (transaction=strict or
    // setStrictTransactional(true)): connectWalk refuses servers that omit
    // X-QWP-Max-Uncommitted-Rows with QwpStrictTransactionMismatchException.
    // False when strict mode was inferred from having no auto-flush triggers, so
    // older servers connect with a one-time warning and client-side limits.
    // Updated under strictModeLock; volatile for lock-free reads on background walks.
    private volatile boolean requireStrictServer;
    // Guarded by connectWalkLock (foreground connectWalk only): ensures the
    // older-server strict-mode warning is logged at most once per sender.
    private boolean isOldServerStrictWarned;
    // Strict mode only: set when the client buffer cannot take another deferred
    // frame of the open transaction and still commit it. Rejects further rows
    // until flush() or rollback() ends the transaction. The rows accepted before
    // it stay in the transaction, including the one whose auto-flush found no
    // room: the room kept for the commit holds them.
    private boolean txnBufferFull;
    // Strict mode only: why the open transaction can no longer commit as one, null while
    // it can. Set when the I/O loop reports that the server refused the transaction, or
    // when a table of the transaction already holds a lower qwp.max.uncommitted.rows the
    // sender learned after it accepted the rows. Every row and flush() throws it until
    // rollback(), reset() or close() ends the transaction.
    private String txnRefusal;
    // FSN of the open transaction's first frame, -1 while it has sent none: the I/O loop
    // names a transaction the server refused by it. sealAndSwapBuffer() keeps it.
    private long txnFirstFsn = -1L;
    // Strict mode only: the largest qwp.max.uncommitted.rows a row of the open transaction
    // was checked against. flush() rechecks the whole transaction only once the server's
    // limit has dropped below it. Reset with the transaction.
    private long txnMaxCheckedRows;
    // Transactional mode: simulation of how the ring packs the open transaction's
    // frames, mirroring MmapSegment's append rule. txnSimSegments counts the
    // segments the transaction's frames occupy (0 = no frame yet) and
    // txnSimRemaining is the raw space left in the last of them.
    private long txnSimRemaining;
    private int txnSimSegments;
    // transaction=on: rows of the open transaction the sender already committed
    // because the transaction outgrew the client buffer, 0 when it did not. Reset
    // with the transaction; committing a part keeps it.
    private long txnRowsCommittedInParts;
    // Action ("rollback()", "reset()", ...) whose rollback frame failed to reach
    // the ring after discardPendingRows() ran; null when no rollback is pending.
    // While non-null, pendingRowCount == 0, currentTableBuffer == null and
    // hasDeferredMessages == true. Completed ahead of any later table(), flush(),
    // drain(), rollback(), reset(), discardTransactionForReuse() or close() so the
    // discarded deferred frames can never commit. Producer thread only.
    private String pendingRollbackAction;
    // Tables with rows in deferred frames of the open transaction, so a commit
    // or rollback resets only those tables' counters. Producer thread only.
    private final ObjList<QwpTableBuffer> txnTables = new ObjList<>();
    // Monotonic stamp incremented by checkTransactionFitsServerLimit() so each
    // spelling chain is summed at most once across txnTables and pendingTables.
    // Producer thread only.
    private long txnLimitCheckEpoch;
    // Logs the reset()-cannot-roll-back warning once per sender.
    private boolean isResetRollbackWarned;
    // Transactional mode: payload bytes of the open transaction's frames on the
    // ring. Reset with the transaction.
    private long txnBytes;
    // Strict mode only: whether the flush the client buffer last refused did fit
    // the whole buffer but not this sender's share of it. Reset with the transaction.
    private boolean isTxnRefusedAtShare;
    // Strict mode only: the size the open transaction would have reached with the
    // flush the client buffer last refused, for the error messages. Reset with the
    // transaction.
    private long txnRefusedBytes;
    // Strict mode only, for the error messages of the flush the client buffer last
    // refused: the segments its frames and the room for the commit need, the part of
    // them only that room needs, the segments the refusing limit (the buffer or this
    // sender's share) allows, and the smallest sf_max_total_bytes that holds the
    // transaction. Reset with the transaction.
    private int txnRefusedCommitSegments;
    private long txnRefusedLimitSegments;
    private long txnRefusedMinTotalBytes;
    private int txnRefusedSegments;
    // Strict mode only: the senders sharing the budget whose share bounds the
    // transaction the client buffer last refused, 1 when no share bounds it
    // (snapshotted at the refusal so a sibling closing later cannot change the
    // error's sharer count); 0 when nothing was refused. Reset with the transaction.
    private int txnRefusedSharers;

    private QwpWebSocketSender(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier
    ) {
        if (endpoints == null || endpoints.isEmpty()) {
            throw new IllegalArgumentException("endpoints must be non-empty");
        }
        this.endpoints = Collections.unmodifiableList(new ArrayList<>(endpoints));
        this.hostTracker = new QwpHostHealthTracker(this.endpoints.size());
        this.authorizationHeaderSupplier = authorizationHeaderSupplier;
        this.tlsConfig = tlsConfig;
        this.encoder = new QwpWebSocketEncoder(DEFAULT_BUFFER_SIZE);
        this.tableBuffers = new CharSequenceObjHashMap<>();
        this.currentTableBuffer = null;
        this.currentTableBufferSnapshotBytes = 0;
        this.currentTableName = null;
        this.connected = false;
        this.closed = false;
        this.autoFlushRows = autoFlushRows;
        this.autoFlushBytes = autoFlushBytes;
        this.autoFlushIntervalNanos = autoFlushIntervalNanos;
        // Until the handshake completes, size the byte trigger without a server
        // cap. applyServerBatchSizeLimit() re-sizes it on connect once the
        // server's X-QWP-Max-Batch-Size is known, and setCursorEngine() once the
        // segment size is.
        recomputeFrameBudget();
        this.globalSymbolDictionary = new GlobalSymbolDictionary();

        int microbatchBufferSize = Math.max(DEFAULT_MICROBATCH_BUFFER_SIZE, autoFlushBytes * 2);
        try {
            this.buffer0 = new MicrobatchBuffer(microbatchBufferSize);
            this.buffer1 = new MicrobatchBuffer(microbatchBufferSize);
        } catch (Throwable t) {
            if (buffer0 != null) {
                buffer0.close();
            }
            encoder.close();
            throw t;
        }
        this.activeBuffer = buffer0;
    }

    /**
     * Creates a new sender and connects to the specified host and port.
     * Uses default auto-flush settings and in-flight window size.
     *
     * @param host server host
     * @param port server HTTP port (WebSocket upgrade happens on same port)
     * @return connected sender
     */
    public static QwpWebSocketSender connect(String host, int port) {
        return connect(host, port, null);
    }

    /**
     * Creates a new sender and connects to the specified host and port.
     * Uses default auto-flush settings and in-flight window size.
     *
     * @param host      server host
     * @param port      server HTTP port
     * @param tlsConfig TLS configuration, or null for plain text
     * @return connected sender
     */
    public static QwpWebSocketSender connect(String host, int port, ClientTlsConfiguration tlsConfig) {
        // Build a memory-mode cursor engine with the same defaults Sender.build
        // uses for an SF-less ws:: connect string (4 MiB segments, 128 MiB cap).
        CursorSendEngine engine = new CursorSendEngine(
                null,
                4L * 1024 * 1024,
                128L * 1024 * 1024,
                CursorSendEngine.DEFAULT_APPEND_DEADLINE_NANOS
        );
        try {
            return connect(
                    host, port, tlsConfig,
                    DEFAULT_AUTO_FLUSH_ROWS, DEFAULT_AUTO_FLUSH_BYTES, DEFAULT_AUTO_FLUSH_INTERVAL_NANOS,
                    null,
                    DurableAckTiers.NONE, engine
            );
        } catch (Throwable t) {
            try {
                engine.close();
            } catch (Throwable ignored) {
                // best-effort
            }
            throw t;
        }
    }

    /**
     * Master connect overload — used by {@code Sender.fromConfig}. Always
     * runs through the cursor SF engine (memory-mode when {@code cursorEngine}
     * was constructed without an {@code sfDir}, file-mode otherwise).
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine
    ) {
        return connect(host, port, tlsConfig, autoFlushRows, autoFlushBytes, autoFlushIntervalNanos,
                authorizationHeader,
                durableAckTiers, cursorEngine, 5_000L);
    }

    /**
     * Connect overload that also configures the {@code close()} drain
     * timeout. {@code 0} or {@code -1} disables the drain (fast close);
     * any positive value bounds the wait for {@code ackedFsn} to catch
     * up to {@code publishedFsn} during {@code close()}.
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis
    ) {
        return connect(host, port, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeader,
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis,
                CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_DURATION_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_RECONNECT_INITIAL_BACKOFF_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_BACKOFF_MILLIS);
    }

    /**
     * Master connect overload — exposes every cursor-pipeline knob the
     * builder can set. The reconnect-policy parameters bound the I/O
     * loop's per-outage retry behavior (see
     * {@link CursorWebSocketSendLoop} javadoc).
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis
    ) {
        return connect(host, port, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeader,
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                Sender.InitialConnectMode.OFF);
    }

    /**
     * Master connect overload — also accepts {@code initialConnectMode}.
     * See {@link Sender.InitialConnectMode} for the value semantics:
     * {@code OFF} fails fast (default), {@code SYNC} retries on the user
     * thread up to the reconnect cap, {@code ASYNC} returns immediately
     * and lets the I/O thread retry in the background.
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode
    ) {
        return connect(host, port, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeader,
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, null, SenderErrorDispatcher.DEFAULT_CAPACITY);
    }

    /**
     * Connect overload with the SenderError dispatcher knobs. {@code errorHandler}
     * may be null to use the loud-not-silent default; {@code errorInboxCapacity}
     * must be {@code >= 1}.
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity
    ) {
        return connect(host, port, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeader,
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                CursorWebSocketSendLoop.DEFAULT_DURABLE_ACK_KEEPALIVE_INTERVAL_MILLIS);
    }

    /**
     * Master connect overload — also accepts the keepalive PING cadence
     * the I/O loop uses while waiting on STATUS_DURABLE_ACK frames.
     * {@code 0} or negative disables this durable-ack PING (caller takes
     * responsibility for prodding the server).
     */
    public static QwpWebSocketSender connect(
            String host,
            int port,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis
    ) {
        return connect(
                singleEndpoint(host, port), tlsConfig,
                autoFlushRows, autoFlushBytes, autoFlushIntervalNanos,
                authorizationHeader,
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, DEFAULT_AUTH_TIMEOUT_MS);
    }

    /**
     * Multi-endpoint variant. {@code endpoints} must be non-empty; the order is the failover
     * preference (single-primary cluster: walk the list until one accepts the upgrade).
     * <p>
     * Delegates to the wider overload that also accepts the connection-listener
     * configuration; passes {@code null} listener and the dispatcher default
     * inbox capacity, matching the contract of the older callers that were
     * written before connection events shipped.
     */
    public static QwpWebSocketSender connect(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, fixedAuthHeader(authorizationHeader),
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs,
                0, null, SenderConnectionDispatcher.DEFAULT_CAPACITY);
    }

    /**
     * Constant-credential form of the connection-listener variant below, kept so callers compiled against
     * the {@code String authorizationHeader} signature keep linking after the parameter became a
     * {@link Supplier}. Wraps the header with {@link #fixedAuthHeader(String)}, which also tags it as a
     * CONSTANT credential for the store-and-forward drainer's terminal policy -- the same thing the older
     * signature implied.
     * <p>
     * A rotating credential goes to {@code connectWithCredentialSupplier} instead, which carries a distinct
     * name precisely so this form keeps its exact descriptor and a bare {@code null} credential stays
     * unambiguous.
     */
    public static QwpWebSocketSender connect(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, fixedAuthHeader(authorizationHeader),
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity);
    }

    /**
     * Multi-endpoint variant that also accepts the async connection-event
     * listener and its dispatcher inbox capacity. Uses the default
     * poison-frame detector threshold.
     * <p>
     * Named apart from {@code connect} rather than overloading it: the constant-credential
     * {@code connect(..., String, ...)} form must keep its exact descriptor for callers compiled against
     * it, and a {@code String} / {@code Supplier<String>} overload pair of equal arity makes a bare
     * {@code null} credential argument ambiguous -- neither parameter type is more specific than the
     * other. A distinct name keeps both forms callable with no cast.
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                CursorWebSocketSendLoop.DEFAULT_POISON_MIN_ESCALATION_WINDOW_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_CATCHUP_CAP_GAP_MIN_ESCALATION_WINDOW_MILLIS,
                DEFAULT_SYMBOL_DICT_RESET_ENABLED,
                DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS,
                DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_KEEPALIVE_INTERVAL_MILLIS);
    }

    /**
     * Constant-credential form of the master overload below, kept so callers compiled against the
     * {@code String authorizationHeader} signature keep linking after the parameter became a
     * {@link Supplier}. Wraps the header with {@link #fixedAuthHeader(String)}, which also tags it as a
     * CONSTANT credential for the store-and-forward drainer's terminal policy -- the same thing the older
     * signature implied.
     * <p>
     * A rotating credential goes to {@code connectWithCredentialSupplier} instead, which carries a distinct
     * name precisely so this form keeps its exact descriptor and a bare {@code null} credential stays
     * unambiguous. Symbol-dictionary recycling defaults to
     * {@link #DEFAULT_SYMBOL_DICT_RESET_ENABLED} / {@link #DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS} /
     * {@link #DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS}; the overload below takes those knobs explicitly.
     * <p>
     * Recycling requires a non-null engine rebuild factory installed via
     * {@link #setEngineRebuildFactory(EngineRebuildFactory)};
     * {@link io.questdb.client.Sender.LineSenderBuilder#build() Sender.LineSenderBuilder.build()}
     * installs one automatically for WebSocket senders.
     */
    public static QwpWebSocketSender connect(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            String authorizationHeader,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, fixedAuthHeader(authorizationHeader),
                durableAckTiers, cursorEngine,
                closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis,
                DEFAULT_SYMBOL_DICT_RESET_ENABLED,
                DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS,
                DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_KEEPALIVE_INTERVAL_MILLIS);
    }

    /**
     * As the twenty-three-arg {@code connect} overload above, but takes the credential as a
     * {@link Supplier} instead of wrapping a constant header -- the rotating-credential counterpart to
     * {@link #connect(List, ClientTlsConfiguration, int, int, long, String, int, CursorSendEngine,
     * long, long, long, long, Sender.InitialConnectMode, SenderErrorHandler, int, long, long, int,
     * SenderConnectionListener, int, int, long, long)}. Kept as its own overload, delegating to the master
     * below with the symbol-dictionary recycle knobs defaulted, so a caller compiled before those knobs'
     * arity moved into the master keeps linking.
     * <p>
     * Recycling requires a non-null engine rebuild factory installed via
     * {@link #setEngineRebuildFactory(EngineRebuildFactory)};
     * {@link io.questdb.client.Sender.LineSenderBuilder#build() Sender.LineSenderBuilder.build()}
     * installs one automatically for WebSocket senders.
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis,
                DEFAULT_SYMBOL_DICT_RESET_ENABLED,
                DEFAULT_SYMBOL_DICT_RESET_THRESHOLD_SYMBOLS,
                DEFAULT_SYMBOL_DICT_RESET_MAX_WAIT_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_KEEPALIVE_INTERVAL_MILLIS);
    }

    /**
     * As the master overload below, with the default {@link Sender.SchemaMode#AUTO}
     * schema contract and the default schema wait. Kept as its own overload so a
     * caller compiled before the schema knobs moved into the master keeps linking.
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis,
                symbolDictResetEnabled, symbolDictResetThresholdSymbols,
                symbolDictResetMaxWaitMillis, keepaliveIntervalMillis,
                Sender.SchemaMode.AUTO, DEFAULT_SCHEMA_WAIT_MILLIS);
    }

    /**
     * As the master overload below, with no {@code owned_by} override.
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis,
            Sender.SchemaMode schemaMode,
            long schemaWaitMillis
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis, symbolDictResetEnabled,
                symbolDictResetThresholdSymbols, symbolDictResetMaxWaitMillis,
                keepaliveIntervalMillis, null, schemaMode, schemaWaitMillis, DEFAULT_SCHEMA_TTL_MILLIS);
    }

    /**
     * As the master overload below, with the default {@link Sender.SchemaMode#AUTO}
     * schema contract and default schema wait.
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis,
            @Nullable String ownedBy
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis, symbolDictResetEnabled,
                symbolDictResetThresholdSymbols, symbolDictResetMaxWaitMillis,
                keepaliveIntervalMillis, ownedBy, false, false, false, Sender.SchemaMode.AUTO,
                DEFAULT_SCHEMA_WAIT_MILLIS, DEFAULT_SCHEMA_TTL_MILLIS);
    }

    /**
     * As the {@code ownedBy} overload above, but also accepts the transactional mode flags
     * ({@code transactional}, {@code strictTransactional}, {@code requireStrictServer})
     * before the initial handshake runs so explicit strict mode can reject servers
     * that do not advertise {@code X-QWP-Max-Uncommitted-Rows} at connect time,
     * while an implicit no-trigger sender connects with a warning and client-side
     * limits. Uses the default schema contract.
     *
     * @throws LineSenderException if a symbol-dictionary recycle setting is out of range
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis,
            @Nullable String ownedBy,
            boolean transactional,
            boolean strictTransactional,
            boolean requireStrictServer
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis, symbolDictResetEnabled,
                symbolDictResetThresholdSymbols, symbolDictResetMaxWaitMillis,
                keepaliveIntervalMillis, ownedBy, transactional, strictTransactional, requireStrictServer,
                Sender.SchemaMode.AUTO, DEFAULT_SCHEMA_WAIT_MILLIS, DEFAULT_SCHEMA_TTL_MILLIS);
    }

    /**
     * As the {@code ownedBy} overload above, but also accepts the schema contract
     * ({@code schema_mode}, {@code schema_wait_millis}, {@code schema_ttl_millis}), with
     * transactional mode off.
     *
     * @throws LineSenderException if a symbol-dictionary recycle or schema setting is out of range
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis,
            @Nullable String ownedBy,
            Sender.SchemaMode schemaMode,
            long schemaWaitMillis,
            long schemaTtlMillis
    ) {
        return connectWithCredentialSupplier(endpoints, tlsConfig, autoFlushRows, autoFlushBytes,
                autoFlushIntervalNanos, authorizationHeaderSupplier, durableAckTiers,
                cursorEngine, closeFlushTimeoutMillis, reconnectMaxDurationMillis,
                reconnectInitialBackoffMillis, reconnectMaxBackoffMillis,
                initialConnectMode, errorHandler, errorInboxCapacity,
                durableAckKeepaliveIntervalMillis, authTimeoutMs, connectTimeoutMs,
                connectionListener, connectionListenerInboxCapacity,
                maxFrameRejections, poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis, symbolDictResetEnabled,
                symbolDictResetThresholdSymbols, symbolDictResetMaxWaitMillis,
                keepaliveIntervalMillis, ownedBy, false, false, false, schemaMode, schemaWaitMillis,
                schemaTtlMillis);
    }

    /**
     * Master connect entry point — accepts the poison-frame detector threshold,
     * symbol-dictionary recycle knobs, idle keepalive PING cadence, auto-create owner
     * ({@code owned_by}), the transactional mode flags ({@code transactional},
     * {@code strictTransactional}, {@code requireStrictServer}), and schema contract
     * ({@code schema_mode}, {@code schema_wait_millis}, {@code schema_ttl_millis}).
     * The transactional flags are applied before the initial handshake runs, so
     * explicit strict mode can reject servers that do not advertise
     * {@code X-QWP-Max-Uncommitted-Rows} at connect time, while an implicit
     * no-trigger sender connects with a warning and client-side limits. The
     * overloads above are kept, delegating here, so callers compiled before these
     * parameters keep linking.
     * <p>
     * Named apart from {@code connect} for the reason given on
     * {@link #connectWithCredentialSupplier(List, ClientTlsConfiguration, int, int, long, Supplier,
     * int, CursorSendEngine, long, long, long, long, Sender.InitialConnectMode, SenderErrorHandler,
     * int, long, long, int, SenderConnectionListener, int)}.
     *
     * @throws LineSenderException if a symbol-dictionary recycle or schema setting is out of range
     */
    public static QwpWebSocketSender connectWithCredentialSupplier(
            List<Endpoint> endpoints,
            ClientTlsConfiguration tlsConfig,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos,
            Supplier<String> authorizationHeaderSupplier,
            int durableAckTiers,
            CursorSendEngine cursorEngine,
            long closeFlushTimeoutMillis,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            Sender.InitialConnectMode initialConnectMode,
            SenderErrorHandler errorHandler,
            int errorInboxCapacity,
            long durableAckKeepaliveIntervalMillis,
            long authTimeoutMs,
            int connectTimeoutMs,
            SenderConnectionListener connectionListener,
            int connectionListenerInboxCapacity,
            int maxFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis,
            boolean symbolDictResetEnabled,
            int symbolDictResetThresholdSymbols,
            long symbolDictResetMaxWaitMillis,
            long keepaliveIntervalMillis,
            @Nullable String ownedBy,
            boolean transactional,
            boolean strictTransactional,
            boolean requireStrictServer,
            Sender.SchemaMode schemaMode,
            long schemaWaitMillis,
            long schemaTtlMillis
    ) {
        if (symbolDictResetThresholdSymbols <= 0
                || symbolDictResetThresholdSymbols > QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE / 2) {
            throw new LineSenderException("symbol_dict_reset_threshold must be > 0 and <= ")
                    .put(QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE / 2).put(": ").put(symbolDictResetThresholdSymbols);
        }
        if (symbolDictResetMaxWaitMillis < 0) {
            throw new LineSenderException("symbol_dict_reset_max_wait_millis must be >= 0: ")
                    .put(symbolDictResetMaxWaitMillis);
        }
        if (symbolDictResetMaxWaitMillis > Long.MAX_VALUE / 1_000_000L) {
            throw new LineSenderException("symbol_dict_reset_max_wait_millis is out of range: ")
                    .put(symbolDictResetMaxWaitMillis);
        }
        if (schemaTtlMillis <= 0) {
            throw new LineSenderException("schema_ttl_millis must be > 0: ")
                    .put(schemaTtlMillis);
        }
        QwpWebSocketSender sender = new QwpWebSocketSender(
                endpoints, tlsConfig,
                autoFlushRows, autoFlushBytes, autoFlushIntervalNanos,
                authorizationHeaderSupplier
        );
        try {
            sender.durableAckTiers = durableAckTiers;
            sender.ownedBy = ownedBy;
            sender.authTimeoutMs = authTimeoutMs;
            sender.connectTimeoutMs = connectTimeoutMs;
            sender.closeFlushTimeoutMillis = closeFlushTimeoutMillis;
            sender.reconnectMaxDurationMillis = reconnectMaxDurationMillis;
            sender.reconnectInitialBackoffMillis = reconnectInitialBackoffMillis;
            sender.reconnectMaxBackoffMillis = reconnectMaxBackoffMillis;
            sender.durableAckKeepaliveIntervalMillis = durableAckKeepaliveIntervalMillis;
            sender.keepaliveIntervalMillis = keepaliveIntervalMillis;
            sender.maxFrameRejections = maxFrameRejections;
            sender.poisonMinEscalationWindowMillis = poisonMinEscalationWindowMillis;
            sender.catchUpCapGapMinEscalationWindowMillis = catchUpCapGapMinEscalationWindowMillis;
            sender.resetEnabled = symbolDictResetEnabled;
            sender.resetThresholdSymbols = symbolDictResetThresholdSymbols;
            sender.resetMaxWaitMillis = symbolDictResetMaxWaitMillis;
            sender.initialConnectMode = initialConnectMode == null
                    ? Sender.InitialConnectMode.OFF
                    : initialConnectMode;
            sender.setTransactional(transactional);
            if (strictTransactional) {
                sender.setStrictTransactional(true, requireStrictServer);
            }
            sender.schemaMode = schemaMode == null ? Sender.SchemaMode.AUTO : schemaMode;
            sender.invalidateRowContract();
            sender.schemaWaitMillis = schemaWaitMillis;
            sender.schemaTtlNanos = TimeUnit.MILLISECONDS.toNanos(schemaTtlMillis);
            if (errorHandler != null) {
                sender.setErrorHandler(errorHandler);
            }
            sender.setErrorInboxCapacity(errorInboxCapacity);
            if (connectionListener != null) {
                sender.setConnectionListener(connectionListener);
            }
            sender.setConnectionListenerInboxCapacity(connectionListenerInboxCapacity);
            if (cursorEngine != null) {
                sender.setCursorEngine(cursorEngine, true);
            }
            sender.ensureConnected();
        } catch (Throwable t) {
            // Preserve t's IDENTITY through the rollback. Sender.build() routes on the
            // exception type -- only UnreplayableSlotException reaches its quarantine
            // handler -- and close() accumulates cleanup errors and ends in
            // rethrowTerminal, so letting a close failure propagate here would REPLACE t
            // and silently demote a recoverable slot back to the permanent build() brick.
            // This rollback always runs inside Sender.build()'s acquireLogical scope, so
            // the logical slot lock is held one frame up. Closing the engine with the
            // default reclaim would unlink the lock file build() is still holding.
            sender.reclaimLogicalSlotLockOnClose = false;
            Misc.freeSuppressing(sender, t);
            throw t;
        }
        return sender;
    }

    /**
     * Creates a sender without connecting. For testing only.
     * <p>
     * This allows unit tests to test sender logic without requiring a real server.
     * Uses default auto-flush settings.
     *
     * @param host server host (not connected)
     * @param port server port (not connected)
     * @return unconnected sender
     */
    public static QwpWebSocketSender createForTesting(String host, int port) {
        return createForTesting(host, port, null);
    }

    public static QwpWebSocketSender createForTesting(String host, int port, String authorizationHeader) {
        return new QwpWebSocketSender(
                singleEndpoint(host, port), null,
                DEFAULT_AUTO_FLUSH_ROWS, DEFAULT_AUTO_FLUSH_BYTES, DEFAULT_AUTO_FLUSH_INTERVAL_NANOS,
                fixedAuthHeader(authorizationHeader)
        );
    }

    /**
     * Creates a sender with custom flow control settings without connecting. For testing only.
     *
     * @param host                   server host (not connected)
     * @param port                   server port (not connected)
     * @param autoFlushRows          rows per batch (0 = no limit)
     * @param autoFlushBytes         bytes per batch (0 = no limit)
     * @param autoFlushIntervalNanos age before flush in nanos (0 = no limit)
     * @return unconnected sender
     */
    public static QwpWebSocketSender createForTesting(
            String host,
            int port,
            int autoFlushRows,
            int autoFlushBytes,
            long autoFlushIntervalNanos
    ) {
        return new QwpWebSocketSender(
                singleEndpoint(host, port), null,
                autoFlushRows, autoFlushBytes, autoFlushIntervalNanos,
                null
        );
    }

    /**
     * Wraps a CONSTANT {@code Authorization} header value as a supplier, tagged so the store-and-forward
     * drainer can tell it apart from an {@code httpTokenProvider}-backed rotating credential. Callers that
     * synthesize a fixed header (a static bearer token, a Basic credential) must route it through here
     * rather than through a bare lambda, or the drainer misreads the credential as rotating.
     * <p>
     * The distinction is load-bearing for the orphan drainer's terminal policy. A {@code 401} against a
     * fixed credential is a permanent misconfiguration, so quarantining the slot immediately is right. The
     * same {@code 401} against a rotating credential can be a recoverable window - clock skew past the
     * token's skew margin, a mid-flight revocation, an identity provider rotating its signing keys - where
     * a later attempt carrying a freshly pulled token succeeds. See
     * {@code BackgroundDrainer.connectWithDurableAckRetry}.
     *
     * @param header the constant header value, or null when no credential is configured
     * @return a tagged supplier yielding {@code header}, or null when {@code header} is null
     */
    public static Supplier<String> fixedAuthHeader(String header) {
        return header == null ? null : new FixedAuthHeader(header);
    }

    /**
     * Wraps a token provider as a DYNAMIC {@code Authorization} header supplier: each {@code get()} pulls the
     * provider's current token, snapshots it, validates it ({@link HttpTokenProvider#validateToken}) and returns
     * {@code "Bearer " + token}. Unlike a bare lambda, the wrapper also carries the provider's
     * {@link HttpTokenProvider#onTokenRejected} back-channel, so a {@code 401} on an upgrade that presented this
     * credential tells the provider - a caching provider then refreshes early - before the connect walk pulls
     * again and retries the same endpoint once with the new token (design/qwp-token-provider-spec.md, section
     * 8.2).
     *
     * @param provider the token provider, or null when no credential is configured
     * @return a dynamic supplier, or null when {@code provider} is null
     */
    public static Supplier<String> tokenProviderAuthHeader(HttpTokenProvider provider) {
        return provider == null ? null : new TokenProviderAuthHeader(provider);
    }

    @Override
    public void at(long timestamp, ChronoUnit unit) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.designatedTimestamp(timestamp, unit);
                sendRow();
                return;
            }
            if (unit == ChronoUnit.NANOS) {
                atNanos(timestamp);
            } else {
                long micros = toMicros(timestamp, unit);
                atMicros(micros);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
    }

    @Override
    public void at(Instant timestamp) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.designatedTimestamp(timestamp);
                sendRow();
                return;
            }
            long micros = timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1000L;
            atMicros(micros);
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
    }

    @Override
    public void atNow() {
        checkNotClosed();
        checkTableSelected();
        try {
            bindingForEffectiveWrite();
            // Server-assigned timestamp - just send the row without designated timestamp
            sendRow();
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
    }

    /**
     * Blocks until {@link #getAckedFsn()} {@code >= targetFsn}, or until
     * {@code timeoutMillis} elapses. Parks in {@link AckWaiters}: the I/O
     * thread wakes it on every ack advance, terminal error and loop close;
     * I/O loop errors surface synchronously via {@code checkError()}.
     * <p>
     * Every wake re-reads the epoch base and the cursor engine through
     * {@link #getAckedFsn()} (base first, then engine, clamped to the durable
     * watermark), so a symbol-dictionary recycle that swaps the engine while a
     * monitor thread is parked here is observed on the next wake instead of
     * pinning the wait to the engine it started on. While the engine is null
     * mid-swap the durable watermark stands in, as in {@link #getAckedFsn()}.
     * Any number of threads may wait at once.
     * <p>
     * Useful for tests and user code that need to confirm a specific publish
     * has been server-acknowledged. Pair with {@link #flushAndGetSequence()} to
     * obtain {@code targetFsn}.
     *
     * @param targetFsn     FSN to wait for; typically {@link #flushAndGetSequence()}'s return value
     * @param timeoutMillis upper bound on the wait; {@code <= 0} returns immediately
     * @return {@code true} if {@code getAckedFsn() >= targetFsn} on return, {@code false} on timeout
     * @throws LineSenderException if the I/O loop has latched a terminal error
     */
    @Override
    public boolean awaitAckedFsn(long targetFsn, long timeoutMillis) {
        checkNotClosed();
        checkRecycleFailure();
        // Surface latched errors before any early-return path, so a caller
        // polling with timeoutMillis <= 0 to drive their own loop sees the
        // throw instead of an indefinite "not yet".
        checkAwaitAckedFsnErrors();
        if (targetFsn < 0L) {
            // -1 is the no-data sentinel: nothing to wait for.
            return true;
        }
        if (getAckedFsn() >= targetFsn) {
            return true;
        }
        if (timeoutMillis <= 0L) {
            return false;
        }
        // Elapsed-versus-budget, not an absolute deadline: toNanos saturates, so
        // Long.MAX_VALUE waits indefinitely instead of wrapping to no wait.
        final long startNanos = System.nanoTime();
        final long budgetNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        Thread me = Thread.currentThread();
        // Registered before the first check: an ack that lands after a check
        // unparks us (or leaves the permit), one that landed before is seen by it.
        ackWaiters.add(me);
        // A pending interrupt makes parkNanos return at once without clearing the
        // flag, turning the wait into a full-core spin. Consume it, remember it,
        // and restore it on the way out, as the close() drain does.
        boolean interrupted = false;
        try {
            while (true) {
                if (getAckedFsn() >= targetFsn) {
                    return true;
                }
                checkAwaitAckedFsnErrors();
                long remaining = budgetNanos - (System.nanoTime() - startNanos);
                if (remaining <= 0L) {
                    return false;
                }
                interrupted |= Thread.interrupted();
                java.util.concurrent.locks.LockSupport.parkNanos(this, remaining);
            }
        } finally {
            ackWaiters.remove(me);
            if (interrupted) {
                me.interrupt();
            }
        }
    }

    /**
     * The error checks {@link #awaitAckedFsn} runs before its early returns and
     * on every poll pass. Snapshots the {@code cursorEngine} volatile: the
     * recycle transitions it non-null -> null -> non-null on the producer
     * thread, so a double read could NPE between the check and the call. The
     * durability latch is transient: it throws while latched and clears once
     * a later periodic sync pass fully succeeds. The loop's own error check
     * lives in {@link #checkConnectionError()}.
     */
    private void checkAwaitAckedFsnErrors() {
        CursorSendEngine engine = cursorEngine;
        if (engine != null) {
            engine.checkDurability();
        }
        checkConnectionError();
        checkRecycleFailure();
        if (closed) {
            // close() keeps acking through its drain, so a waiter whose target the
            // drain reaches still returns true. Once the loop is down no ack can
            // ever land: throw as the entry check would, instead of sleeping to
            // the deadline. The loop signals the waiters after clearing running.
            CursorWebSocketSendLoop loop = cursorSendLoop;
            if (loop == null || !loop.isRunning()) {
                throw new LineSenderException("Sender is closed");
            }
        }
    }

    /**
     * Adds a BINARY column value to the current row. The bytes are written
     * verbatim with no encoding or transformation. A {@code null} array
     * reference is rejected so the NULL contract stays explicit (use the null
     * bitmap instead). An empty array is accepted and remains a present,
     * zero-length BINARY value, distinct from an omitted/null value.
     */
    @Override
    public QwpWebSocketSender binaryColumn(CharSequence columnName, byte[] value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.binaryColumn(columnName, value);
                return this;
            }
            if (value == null) {
                throw new LineSenderException(
                        "BINARY value cannot be null; mark the row null via the null bitmap instead");
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_BINARY, true);
            if (col != null) {
                col.addBinary(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Overrides the {@link Sender} interface default so the closed-sender
     * check fires before the null-slice check. Without this override, the
     * default throws "BINARY slice cannot be null" on a closed sender,
     * obscuring the canonical "Sender is closed" error.
     */
    @Override
    public QwpWebSocketSender binaryColumn(CharSequence columnName, DirectByteSlice slice) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.binaryColumn(columnName, slice);
                return this;
            }
            if (slice == null) {
                throw new LineSenderException(
                        "BINARY slice cannot be null; mark the row null via the null bitmap instead");
            }
            return binaryColumn(columnName, slice.ptr(), slice.size());
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
    }

    /**
     * Zero-allocation BINARY overload: copies {@code len} bytes from native
     * memory at {@code ptr} into the column. See
     * {@link Sender#binaryColumn(CharSequence, long, long)} for the contract.
     */
    @Override
    public QwpWebSocketSender binaryColumn(CharSequence columnName, long ptr, long len) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.binaryColumn(columnName, ptr, len);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_BINARY, true);
            if (col != null) {
                col.addBinary(ptr, len);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender boolColumn(CharSequence columnName, boolean value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.boolColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_BOOLEAN, false);
            if (col != null) {
                col.addBoolean(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public DirectByteSlice bufferView() {
        throw new LineSenderException("bufferView() is not supported for WebSocket sender");
    }

    /**
     * Adds a BYTE column value to the current row.
     *
     * @param columnName the column name
     * @param value      the byte value
     * @return this sender for method chaining
     */
    public QwpWebSocketSender byteColumn(CharSequence columnName, byte value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.byteColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_BYTE, false);
            if (col != null) {
                col.addByte(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public void cancelRow() {
        checkNotClosed();
        if (currentTableBuffer != null) {
            currentTableBuffer.cancelCurrentRow();
            currentTableBuffer.rollbackUncommittedColumns();
        }
        invalidateRowContract();
    }

    /**
     * Adds a CHAR column value to the current row.
     * <p>
     * CHAR is stored as a 2-byte UTF-16 code unit in QuestDB.
     *
     * @param columnName the column name
     * @param value      the character value
     * @return this sender for method chaining
     */
    public QwpWebSocketSender charColumn(CharSequence columnName, char value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.charColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_CHAR, false);
            if (col != null) {
                col.addShort((short) value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Closes the sender: flushes user-thread state into the engine, drains
     * acked data within {@code close_flush_timeout}, stops the I/O loop,
     * closes the orphan-drainer pool, and frees buffers.
     * <p>
     * A row the caller started and did not finish with {@code at()} or
     * {@code atNow()} is dropped, as {@link #cancelRow()} drops it. The rows
     * that are complete are flushed.
     * <p>
     * Worst-case latency budget (dominant contributors, sequential):
     * <ul>
     *   <li>bounded drain: up to {@code close_flush_timeout} when the server
     *       is slow or unreachable ({@code <= 0} opts out);</li>
     *   <li>I/O loop stop: the shutdown-latch await is untimed, but the loop
     *       exits promptly unless the I/O thread sits inside a blocking
     *       native connect — bounded by {@code connect_timeout}, or by the
     *       OS SYN-retry deadline (60-130s on Linux) when the default
     *       {@code 0} is in effect. Background drainer walks never delay
     *       this stop: they run lock-free on private round cursors and
     *       never hold anything the foreground waits on (see
     *       {@link #buildAndConnect});</li>
     *   <li>drainer pool: drainers still in their connect-retry phase are
     *       stop-signaled immediately (exit within ~50ms); drainers actively
     *       replaying frames get a 2.5s grace window plus a 0.5s stop window
     *       — worst case ~3s when a drainer sits in a blocking native
     *       connect (15s background deadline) and must be abandoned to exit
     *       on its own;</li>
     *   <li>SF manager stop: normally immediate, bounded by 5s when its worker
     *       is stuck in a filesystem operation. On timeout the slot remains
     *       locked rather than being exposed to a stale worker.</li>
     * </ul>
     */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            // Interrupt-neutral for the duration, the same shape QwpQueryClient.close() and
            // FileTokenStore.load()/save() use. PoolHousekeeper.stop() interrupts a housekeeper blocked in
            // a pooled credential pull, while SenderPool's provider-free private driver may interrupt an
            // unexpected overrun in a direct recovery operation. The interrupted thread can then run
            // senderPool.reapIdle() or a startup-recovery step's finally, both of which close a delegate.
            // A CARRIED flag is fatal to that close: CountDownLatch.await(t, u) tests Thread.interrupted() before it
            // ever consults the latch, so CursorWebSocketSendLoop.close()'s shutdown await would throw
            // having waited 0 ms, take the failed-stop path, and report the SF slot flock still held --
            // the exact outcome the interrupt was added to prevent. Worse, that path re-asserts the
            // flag, so every remaining delegate in the same reap sweep failed the same way.
            //
            // Clearing it here restores the intended meaning: the interrupt breaks the operation it was
            // aimed at, and the teardown that follows runs normally. drainOnClose() also records and consumes
            // an interrupt delivered while it is pacing that wait; restoring it before the I/O-loop shutdown
            // would make the next CountDownLatch.await fail at 0ms after a successful ACK drain. Carry both
            // observations to this outer boundary, after every teardown wait. An interrupt that instead lands
            // during the I/O-loop shutdown still reaches that await and takes its genuine failed-stop branch.
            final boolean[] restoreInterrupt = {Thread.interrupted()};
            try {
                close0(restoreInterrupt);
            } finally {
                if (restoreInterrupt[0]) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void close0(boolean[] restoreInterrupt) {
        healthTracker.closed();
        Runnable hook = closeStartedHook;
        closeStartedHook = null;
        if (hook != null) {
            try {
                hook.run();
            } catch (Throwable t) {
                // A test witness must never prevent production resource cleanup.
                LOG.error("Error in close-started test hook: {}", String.valueOf(t));
            }
        }
        boolean ioThreadStopped = true;
        // Captures the first error from the flush/drain path AND any
        // secondary errors from cleanup steps (added via addSuppressed).
        // Silently swallowing any of these would hide latched terminal
        // SenderError HALTs (server-side rejections like MESSAGE_TOO_BIG,
        // SCHEMA_MISMATCH HALT) from users who only call close() and
        // never call flush() afterwards.
        Throwable terminalError = null;
        // Snapshot the exact terminal error instance that a user-thread
        // API call ALREADY caught (via flush()/at()) before close() ran.
        // If flushPendingRows/drainOnClose below also rethrow the same
        // instance, dropping it at the final rethrow avoids
        // try-with-resources self-suppression: Throwable.addSuppressed
        // raises IllegalArgumentException when primary == suppressed.
        // Must stay this single read: the snapshot needs the identity of
        // the error the user already owns, and only
        // getSynchronouslySurfacedError() holds it. Deriving it from two
        // separate latch reads races the I/O thread -- a terminal latched
        // between the reads would be adopted as user-owned and silently
        // dropped (see CloseOwnershipRaceTest).
        Throwable alreadyOwnedByUser = cursorSendLoop != null
                ? cursorSendLoop.getSynchronouslySurfacedError() : null;

        try {
            // The flush/commit/seal trio needs only the engine: rows are
            // encoded into the SF ring on the user thread. The loop-only
            // members below (checkUnsurfacedError, drainOnClose) keep
            // their own gate -- with no I/O loop nothing can advance
            // acks, so draining would only stall for the full timeout.
            // Also covers createForTesting() teardown and connect()
            // rollback paths where the loop (or both) may be null.
            if (connectionError.get() == null && cursorEngine != null) {
                // 1) Flush user-thread state into the engine (encoded
                //    rows -> mmap'd / malloc'd ring). After this, the
                //    cursor engine's publishedFsn reflects the final
                //    target the I/O loop must drive ackedFsn up to.
                //    A pre-flight rejection means this batch cannot fit
                //    the current cap however it is split. It is
                //    RETAINED by design so it can go out once a
                //    larger-cap node is reached -- but on close there is
                //    no later flush, and letting the throw escape here
                //    skips sendCommitMessage, sealAndSwapBuffer and
                //    drainOnClose, abandoning every row an earlier
                //    successful flush already published. The message
                //    that path emits tells the caller to close the
                //    sender to discard the batch, so honour that:
                //    discard it, remember the error, and let the rest of
                //    close() run. rethrowTerminal below still surfaces it.
                boolean isServerRollbackEnabled = serverRollbackEnabled;
                boolean isLoopLive = cursorSendLoop != null && cursorSendLoop.getTerminalError() == null;
                boolean hasDiskBarrierNeed = !isServerRollbackEnabled
                        && cursorEngine.sfDir() != null
                        && Math.max(lastCommitBoundaryFsn, cursorEngine.recoveredCommitBoundaryFsn())
                                > cursorEngine.ackedFsn();
                if (pendingRollbackAction != null) {
                    // A prior rollback(), reset(), or discardTransactionForReuse() already
                    // discarded the pending rows and left the rollback pending. Never fall
                    // through to the non-strict commit path below: publish the rollback
                    // frame when the server supports it (blocking while the loop is live,
                    // non-blocking when halted or absent), or non-blockingly as an on-disk
                    // barrier when an unacked commit precedes the deferred tail so later
                    // sessions cannot erase the orphan-tail boundary; otherwise leave the
                    // deferred frames uncommitted for connection close / orphan-tail recovery.
                    if (hasDeferredMessages && (isServerRollbackEnabled || hasDiskBarrierNeed)) {
                        try {
                            completePendingRollback(isServerRollbackEnabled && isLoopLive, isServerRollbackEnabled);
                        } catch (Throwable t) {
                            terminalError = captureCloseErrorIfUnowned(terminalError, t, alreadyOwnedByUser);
                        }
                    } else {
                        long committedRows = txnRowsCommittedInParts;
                        String action = pendingRollbackAction;
                        clearTransactionState();
                        pendingRollbackAction = null;
                        warnRollbackCommittedInParts(action, committedRows);
                    }
                } else if (strictTransactional) {
                    // A strict transaction commits only on an explicit flush(), so
                    // closing without one discards it. The pending rows never left the
                    // client. The frames of the open transaction already sent stay
                    // uncommitted: a server with rollback support discards them on the
                    // rollback frame, whose ack the drain below waits for while the loop
                    // is live (or appends non-blockingly when the loop is halted/absent);
                    // on a disk ring with an unacked commit below, append [R] non-blockingly
                    // even without server rollback support so later sessions cannot resurrect
                    // the deferred tail; any other case relies on connection close and
                    // orphan-tail recovery.
                    warnDiscardedTransaction("close()");
                    discardPendingRows();
                    if (hasDeferredMessages && (isServerRollbackEnabled || hasDiskBarrierNeed)) {
                        try {
                            if (publishRollbackFrame(isServerRollbackEnabled && isLoopLive)) {
                                if (isServerRollbackEnabled) {
                                    lastCommitBoundaryFsn = cursorEngine.publishedFsn();
                                }
                                clearTransactionState();
                            }
                        } catch (Throwable t) {
                            terminalError = captureCloseErrorIfUnowned(terminalError, t, alreadyOwnedByUser);
                        }
                    }
                } else {
                    // A row the caller started and never finished with at() or atNow()
                    // is not part of the batch. Drop it, as cancelRow() does, so the
                    // complete rows still go out.
                    try {
                        rollbackRow();
                        flushPendingRows(deferCommit, false);
                    } catch (BatchTooLargeForCapException e) {
                        resetTableBuffersAfterFlush();
                        terminalError = captureCloseErrorIfUnowned(terminalError, e, alreadyOwnedByUser);
                    } catch (Throwable t) {
                        // Same reasoning as the pre-flight rejection above, for the
                        // failures a size check cannot see: sealAndSwapBuffer's
                        // buffer-recycle timeout and appendBlocking's backpressure
                        // deadline. Letting those escape to the outer catch skipped
                        // sendCommitMessage, sealAndSwapBuffer and drainOnClose -- so a
                        // flush that had already published deferred dictionary chunks
                        // left their group open forever, and every row an EARLIER
                        // successful flush published was abandoned unacked. The batch is
                        // NOT discarded here (unlike the over-cap case, this failure is
                        // not a verdict on the batch's contents), but the rest of close()
                        // must still run. rethrowTerminal below surfaces it.
                        terminalError = captureCloseErrorIfUnowned(terminalError, t, alreadyOwnedByUser);
                    }
                    if (!deferCommit && hasDeferredMessages) {
                        sendCommitMessage();
                    }
                    if (activeBuffer != null && activeBuffer.hasData()) {
                        sealAndSwapBuffer();
                        if (!deferCommit) {
                            lastCommitBoundaryFsn = cursorEngine.publishedFsn();
                        }
                    }
                }
                // 2) Safety-net rethrow: surface the latched terminal
                //    error only when no other channel has already
                //    delivered THIS terminal to the user. "Already
                //    delivered" means either the producer thread saw it
                //    synchronously via flush()/append() (checkUnsurfacedError
                //    is silent in that case) or the async dispatcher
                //    actually delivered the latched terminal to a
                //    user-installed custom handler
                //    (hasDeliveredTerminalToCustomHandler, checked here).
                //    The test is terminal-specific on purpose: an earlier
                //    routine RETRIABLE rejection delivered to the
                //    handler must NOT suppress a later genuine TERMINAL
                //    error (the "any error ever" flag did, silently
                //    losing it). It also stays false when the terminal
                //    reached only the default handler after a
                //    setErrorHandler(null) revert, or is still
                //    queued/abandoned behind a slow handler -- so a
                //    config-string-only caller, and a reverting caller,
                //    both still get the loud rethrow on shutdown.
                boolean terminalOwnedByCustomHandler = errorDispatcher != null
                        && errorDispatcher.hasDeliveredTerminalToCustomHandler();
                if (cursorSendLoop != null && !terminalOwnedByCustomHandler) {
                    cursorSendLoop.checkUnsurfacedError();
                }
                // 3) Bounded drain: block until the server has ACK'd
                //    everything we just published, or until the
                //    configured timeout elapses. closeFlushTimeoutMillis
                //    <= 0 opts out (fast close, may lose memory-mode
                //    data on JVM exit). Pass the same ownership flag the
                //    step-2 safety net used: when the custom handler
                //    already owns THIS terminal, the drain must stop on it
                //    without re-throwing (re-throwing would double-signal
                //    an error the user already handled). Otherwise the
                //    drain keeps the loud safety net and surfaces it.
                if (cursorSendLoop != null && closeFlushTimeoutMillis > 0L) {
                    drainOnClose(terminalOwnedByCustomHandler, restoreInterrupt);
                }
            }
        } catch (Throwable t) {
            terminalError = captureCloseErrorIfUnowned(terminalError, t, alreadyOwnedByUser);
        }

        // Clear any interrupt that landed during step 1-3 before joining the I/O
        // thread so cursorSendLoop.close() does not immediately abort its await;
        // restoreInterrupt restores the flag when close0() exits.
        if (Thread.interrupted()) {
            restoreInterrupt[0] = true;
        }

        // Shut down the I/O thread before closing the socket or buffers
        // it may be using. Must run even if the flush above failed.
        if (cursorSendLoop != null) {
            try {
                cursorSendLoop.close();
            } catch (Throwable e) {
                ioThreadStopped = false;
                LOG.error("Error closing cursor send loop: {}", String.valueOf(e));
                terminalError = captureCloseError(terminalError, e);
            }
        }
        // Drainer pool closes after the foreground I/O loop is wound
        // down. Drainers share buildAndConnect's endpoint walk and
        // hostTracker state with the foreground (never its observable
        // connection state or event stream), but their
        // connect gate is their own stop flag — NOT the foreground
        // loop's liveness — so the pool's graceful-drain window below
        // still lets in-flight drainers finish (including reconnects)
        // even though cursorSendLoop is already stopped.
        if (drainerPool != null) {
            try {
                drainerPool.close();
            } catch (Throwable e) {
                LOG.error("Error closing drainer pool: {}", String.valueOf(e));
                terminalError = captureCloseError(terminalError, e);
            }
        }
        // Nothing pulls a credential any more (or, after a failed stop, the registry's linger outlasts the
        // straggler), so the shared token provider may go.
        releaseCredentialLease();

        // Always free resources the I/O thread never touches:
        // encoder and table buffers are user-thread-only.
        try {
            encoder.close();
            ObjList<CharSequence> keys = tableBuffers.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                CharSequence key = keys.getQuick(i);
                if (key != null) {
                    Misc.free(tableBuffers.get(key));
                }
            }
            tableBuffers.clear();
            firstSpellings.clear();
            pendingTables.clear();
        } catch (Throwable t) {
            LOG.error("Error closing encoder or table buffers: {}", String.valueOf(t));
            terminalError = captureCloseError(terminalError, t);
        }

        if (!ioThreadStopped) {
            // The worker may still touch every resource below. Hand the
            // complete sender-owned tail to its exit path rather than
            // permanently leaking everything except the engine. The
            // callback is idempotence-gated by closeRemainingResources().
            if (ownsCursorEngine && cursorEngine != null) {
                retainedEngine = cursorEngine;
            }
            Runnable closeCallback = () -> closeRemainingResources(null);
            if (cursorSendLoop != null && cursorSendLoop.delegateClose(closeCallback)) {
                rethrowTerminal(terminalError);
                return;
            }
            // The worker exited between close() failing and delegation.
            // Cleanup is safe here and its failures remain suppressed on
            // the original close error.
            terminalError = closeRemainingResources(terminalError);
        } else {
            terminalError = closeRemainingResources(terminalError);
        }

        // If close() ended up holding the same instance the user already
        // caught earlier, suppress the rethrow. The user's catch block
        // wraps close() (try-with-resources), and Throwable refuses
        // self-suppression.
        if (terminalError != null && terminalError == alreadyOwnedByUser) {
            terminalError = null;
        }
        rethrowTerminal(terminalError);
    }

    @TestOnly
    public boolean isCloseCleanupComplete() {
        return closeCleanupComplete;
    }

    /**
     * {@inheritDoc}
     * <p>
     * Tracks the foreground connection only; orphan-slot drainers report through
     * {@link BackgroundDrainerListener} and the error handler.
     */
    @Override
    public ConnectionHealth health() {
        return healthTracker.snapshot();
    }

    /**
     * Hands this sender the registry lease of the {@code token_provider} its credential comes from; the sender
     * releases it when it closes. {@code Sender.LineSenderBuilder.build()} calls this right after connecting. A
     * lease handed to a sender that is already closed is released at once.
     */
    public void setCredentialLease(QuietCloseable lease) {
        this.credentialLease = lease;
        if (closed) {
            releaseCredentialLease();
        }
    }

    private void releaseCredentialLease() {
        QuietCloseable lease = credentialLease;
        credentialLease = null;
        if (lease != null) {
            try {
                lease.close();
            } catch (Throwable e) {
                LOG.error("Error releasing the token provider lease: {}", String.valueOf(e));
            }
        }
    }

    /**
     * The store-and-forward send loop, for asserting ack/trim counters in
     * integration tests. Null until the first connect.
     */
    @TestOnly
    public CursorWebSocketSendLoop cursorSendLoopForTest() {
        return cursorSendLoop;
    }

    /**
     * True once the store-and-forward slot flock has been released. False
     * means an I/O or manager worker did not stop and close() retained the
     * lock and worker-reachable resources; the owning pool must keep the slot
     * index reserved instead of reusing the still-locked dir.
     * <p>
     * Not a one-shot snapshot: when close() left engine cleanup pending on a
     * manager-worker quiescence or I/O-thread exit path, this re-probes the
     * retained engine and latches true the moment that cleanup completes — pools re-probe retired
     * slots through this getter to recover their capacity. Reset to false by a
     * recycle that rebuilds the engine (the fresh engine holds the flock
     * again); otherwise latches false→true. Cheap (volatile reads on every common
     * path) so pools may call it under their capacity lock; only the rare
     * orphaned-retry state below does more.
     * <p>
     * The probe is also the recovery surface for a retained engine whose
     * flock-release retry fell off the shared driver because the driver
     * thread could not start (e.g. OOM at thread creation): close() is
     * one-shot, so without the re-arm below that slot's capacity would stay
     * lost until process exit.
     */
    public boolean isSlotLockReleased() {
        if (slotLockReleased) {
            return true;
        }
        CursorSendEngine engine = retainedEngine;
        if (engine != null) {
            if (engine.isCloseCompleted()) {
                // Benign latch race: concurrent callers may both observe the
                // completed cleanup and both write true.
                slotLockReleased = true;
                return true;
            }
            engine.ensureFlockReleaseRetryScheduled();
        }
        return false;
    }

    /**
     * Registers a callback for confirmed SF slot-lock release. Pools use this
     * to wake borrowers without waiting for a timeout or housekeeper tick.
     */
    public void setSlotLockReleaseListener(Runnable listener) {
        slotLockReleaseListener = listener;
        if (listener != null && slotLockReleased) {
            listener.run();
        }
    }

    @TestOnly
    public void setSlotLockReleasedForTesting(boolean isReleased) {
        slotLockReleased = isReleased;
    }

    @Override
    public Sender decimalColumn(CharSequence name, Decimal64 value) {
        checkNotClosed();
        if (value == null || value.isNull()) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.decimalColumn(name, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DECIMAL64, true);
            if (col != null) {
                col.addDecimal64(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender decimalColumn(CharSequence name, Decimal128 value) {
        checkNotClosed();
        if (value == null || value.isNull()) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.decimalColumn(name, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DECIMAL128, true);
            if (col != null) {
                col.addDecimal128(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender decimalColumn(CharSequence name, Decimal256 value) {
        checkNotClosed();
        if (value == null || value.isNull()) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.decimalColumn(name, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DECIMAL256, true);
            if (col != null) {
                col.addDecimal256(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender decimalColumn(CharSequence name, CharSequence value) {
        checkNotClosed();
        if (value == null || value.length() == 0) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.decimalColumn(name, value, currentDecimal256);
                return this;
            }
            currentDecimal256.ofString(value);
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DECIMAL256, true);
            if (col != null) {
                col.addDecimal256(currentDecimal256);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender doubleArray(@NotNull CharSequence name, double[] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.doubleArray(name, values);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DOUBLE_ARRAY, true);
            if (col != null) {
                col.addDoubleArray(values);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender doubleArray(@NotNull CharSequence name, double[][] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.doubleArray(name, values);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DOUBLE_ARRAY, true);
            if (col != null) {
                col.addDoubleArray(values);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender doubleArray(@NotNull CharSequence name, double[][][] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.doubleArray(name, values);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DOUBLE_ARRAY, true);
            if (col != null) {
                col.addDoubleArray(values);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender doubleArray(CharSequence name, DoubleArray array) {
        checkNotClosed();
        if (array == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.doubleArray(name, array);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_DOUBLE_ARRAY, true);
            if (col != null) {
                col.addDoubleArray(array);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender doubleColumn(CharSequence columnName, double value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.doubleColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_DOUBLE, true);
            if (col != null) {
                col.addDouble(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Adds a FLOAT column value to the current row.
     *
     * @param columnName the column name
     * @param value      the float value
     * @return this sender for method chaining
     */
    public QwpWebSocketSender floatColumn(CharSequence columnName, float value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.floatColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_FLOAT, true);
            if (col != null) {
                col.addFloat(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Encodes pending rows into the cursor engine and returns once the data
     * is published into the engine — in-RAM for memory mode, on-disk for
     * store-and-forward mode. {@code flush()} does <b>not</b> wait for the
     * server to acknowledge the batches; ACKs arrive asynchronously and the
     * background I/O loop trims acked frames out of the engine independently.
     * <p>
     * If the engine's cursor ring is at the {@code sf_max_total_bytes} cap,
     * {@code flush()} blocks while the I/O loop drains acked frames and
     * frees space, up to {@code sf_append_deadline_millis} (default 30 s);
     * on deadline expiry, this method throws.
     * <p>
     * For close-time drain semantics — waiting for the server to ACK
     * everything published before shutting the I/O loop down — use
     * {@link io.questdb.client.Sender.LineSenderBuilder#closeFlushTimeoutMillis(long)}.
     * <p>
     * If a WebSocket send, receive, ACK timeout, server error ACK, invalid
     * ACK, or server close is observed after the connection has been
     * established, the sender enters a terminal failed state. The first
     * failure is retained and subsequent public operations rethrow the same
     * {@link LineSenderException}. Create a new sender to resume sending.
     *
     * @throws LineSenderException if the sender is closed, a row is still
     *                             in progress, connection setup fails, the
     *                             engine cap deadline expires, or a terminal
     *                             WebSocket failure is observed
     */
    @Override
    public void flush() {
        checkRecycleFailure();
        flushAndGetSequence();
    }

    /**
     * Same as {@link #flush()} but returns the highest FSN published into the
     * cursor engine by this call. Producer-side correlation handle: the user
     * logs {@code (returnedFsn, domainContext)} alongside the data, then joins
     * to the {@link SenderError#getFromFsn()} / {@link SenderError#getToFsn()}
     * span when an async error is delivered.
     *
     * <p>Returns {@code -1} when nothing was published (no active buffer with
     * data). The legacy {@link #flush()} discards this value.
     *
     * @return highest FSN published into the engine, or {@code -1} if no data
     */
    @Override
    public long flushAndGetSequence() {
        checkNotClosed();
        checkRecycleFailure();
        if (cursorEngine != null) {
            cursorEngine.checkDurability();
        }
        ensureNoInProgressRow();
        ensureConnected();

        long beforeFsn = cursorEngine != null ? cursorEngine.publishedFsn() : -1L;

        if (pendingRollbackAction != null) {
            completePendingRollback();
        }

        if (strictTransactional) {
            // Before anything goes out: a commit the server would refuse must not.
            checkTransactionNotRefused();
            checkTransactionFitsServerLimit();
        }

        // Cursor SF: append happens on the user thread inside
        // sealAndSwapBuffer, so by the time we reach here every encoded batch
        // is published in its mmap'd segment. PERIODIC stable-storage barriers
        // run independently in the manager. No processingCount to drain and no
        // awaitPendingAcks here; just surface any I/O thread error.
        try {
            flushPendingRows(deferCommit, false);
        } finally {
            invalidateRowContract();
        }
        if (!deferCommit && hasDeferredMessages) {
            sendCommitMessage();
        }
        if (activeBuffer != null && activeBuffer.hasData()) {
            sealAndSwapBuffer();
            if (!deferCommit) {
                // Same residual-seal boundary update as close(): a
                // non-deferred residual publish is commit-bearing and must be
                // covered by close-time drains, or drainOnClose would return
                // before its ack and memory-mode data could be lost on exit.
                lastCommitBoundaryFsn = cursorEngine.publishedFsn();
            }
        }
        cursorSendLoop.checkError();
        checkConnectionError();

        long afterFsn = cursorEngine != null ? cursorEngine.publishedFsn() : -1L;
        return afterFsn > beforeFsn ? fsnEpochBase + afterFsn : -1L;
    }

    /**
     * Flushes pending rows and blocks until the server has acknowledged
     * every frame published so far (the current published-FSN watermark),
     * or until {@code timeoutMillis} elapses.
     * <p>
     * This override uses <b>watermark semantics</b> rather than per-call
     * semantics: it waits for the global {@code publishedFsn()}, not just
     * the FSN returned by the flush in this call. This is necessary because
     * {@link #flushAndGetSequence()} now returns {@code -1} when no data
     * was published by the call, and the default {@link Sender#drain}
     * implementation ({@code awaitAckedFsn(flushAndGetSequence(), timeout)})
     * would short-circuit immediately on an empty flush even when prior
     * publishes remain unacknowledged.
     * <p>
     * Close-time drain ({@code #drainOnClose()}) already uses the same
     * watermark approach directly.
     *
     * @param timeoutMillis upper bound on the wait; {@code <= 0} returns
     *                      the current state without blocking (the flush
     *                      still happens before the check)
     * @return {@code true} if the server has acknowledged every published
     *         frame on return, {@code false} on timeout
     * @throws LineSenderException if the transport has latched a terminal error
     */
    @Override
    public boolean drain(long timeoutMillis) {
        checkRecycleFailure();
        flush();
        long targetRaw = cursorEngine != null ? cursorEngine.publishedFsn() : -1L;
        long targetFsn = targetRaw < 0 ? targetRaw : fsnEpochBase + targetRaw;
        return awaitAckedFsn(targetFsn, timeoutMillis);
    }

    /**
     * Adds a GEOHASH column value to the current row from pre-packed bits and
     * an explicit bit precision. Bits above {@code precisionBits} are masked
     * off and never reach the wire, so callers may pass an unmasked long.
     * <p>
     * Precision is locked the first time a value is added to the column: every
     * subsequent row must use the same precision. Precision must be in
     * {@code [1, 60]}.
     *
     * @param columnName    the column name
     * @param bits          packed geohash; low {@code precisionBits} bits significant
     * @param precisionBits number of significant bits, 1..60
     * @return this sender for method chaining
     */
    @Override
    public QwpWebSocketSender geoHashColumn(CharSequence columnName, long bits, int precisionBits) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.geoHashColumn(columnName, bits, precisionBits);
                return this;
            }
            if (precisionBits < 1 || precisionBits > 60) {
                throw new LineSenderException(
                        "invalid GEOHASH precision: " + precisionBits + " (must be 1-60)");
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_GEOHASH, true);
            if (col != null) {
                col.addGeoHash(maskGeoHashBits(bits, precisionBits), precisionBits);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Adds a GEOHASH column value from a base32 geohash string (e.g. "u33d8").
     * The string is decoded as 5 bits per character; precision is set to
     * {@code value.length() * 5} and locked at the column on first use. The
     * accepted alphabet is digits {@code 0-9} plus {@code b c d e f g h j k m n
     * p q r s t u v w x y z}, case insensitive ({@code a, i, l, o} are
     * reserved). Maximum 12 characters (60 bits).
     *
     * @param columnName the column name
     * @param value      base32 geohash string, 1..12 characters; must not be null
     * @return this sender for method chaining
     * @throws LineSenderException if the string is null, empty, too long, or
     *                             contains a non-base32 character
     */
    @Override
    public QwpWebSocketSender geoHashColumn(CharSequence columnName, CharSequence value) {
        checkNotClosed();
        checkTableSelected();
        final long bits;
        final int len;
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.geoHashColumn(columnName, value);
                return this;
            }
            if (value == null) {
                throw new LineSenderException(
                        "GEOHASH string cannot be null; mark the row null via the null bitmap instead");
            }
            len = value.length();
            if (len == 0) {
                throw new LineSenderException("GEOHASH string cannot be empty");
            }
            if (len > 12) {
                throw new LineSenderException(
                        "GEOHASH string exceeds 12 characters: " + len);
            }
            try {
                bits = Numbers.parseGeoHashBase32(value, 0, len);
            } catch (NumericException e) {
                throw new LineSenderException("invalid GEOHASH string: ").put(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return geoHashColumn(columnName, bits, len * 5);
    }

    /**
     * Highest FSN that has been server-acknowledged. Rejections never advance
     * the watermark. Returns {@code -1} only while nothing has ever been
     * published in this sender's lifetime. On a live sender the value never
     * collapses back to {@code -1}: after a symbol-dictionary recycle the
     * accessor keeps reporting the last pre-swap durable watermark until the
     * fresh epoch publishes. (After {@code close()} the reading is
     * unspecified.)
     * <p>
     * Snapshot accessor — for a bounded wait, use
     * {@link #awaitAckedFsn(long, long)}.
     */
    @Override
    public long getAckedFsn() {
        // Read fsnEpochBase FIRST, then cursorEngine: the recycle writes
        // engine=null -> base+=L+1 -> engine=fresh, so a reader that saw the
        // NEW base is ordered after the null write and can only observe null
        // or the fresh engine -- never (new base, stale engine), which would
        // fabricate an FSN above anything ever published. The clamp against
        // lastRecycleDurableFsn keeps the other torn pair (old base, fresh
        // engine) from reading below a value already returned. Sender is
        // documented single-threaded; this keeps best-effort monitor reads
        // truthful rather than promising thread safety.
        long base = fsnEpochBase;
        Runnable witness = ackedFsnReadWitness;
        if (witness != null) {
            witness.run();
        }
        CursorSendEngine engine = cursorEngine;
        return engine != null ? Math.max(lastRecycleDurableFsn, base + engine.ackedFsn()) : lastRecycleDurableFsn;
    }

    /**
     * Number of background orphan-slot drainers this sender is currently
     * running. Returns 0 when {@code drain_orphans} is disabled or no
     * orphan slots were discovered at startup. Carries the same lax
     * cleanup race as the underlying pool — a drainer that finished
     * moments ago may still count for a few ms.
     */
    public int getActiveBackgroundDrainers() {
        BackgroundDrainerPool pool = drainerPool;
        return pool == null ? 0 : pool.getActiveCount();
    }

    /**
     * Returns the auto-flush byte threshold.
     */
    public int getAutoFlushBytes() {
        return autoFlushBytes;
    }

    /**
     * Returns the auto-flush interval in nanoseconds (0 = interval-based auto-flush disabled).
     */
    public long getAutoFlushIntervalNanos() {
        return autoFlushIntervalNanos;
    }

    /**
     * Returns the auto-flush row threshold.
     */
    public int getAutoFlushRows() {
        return autoFlushRows;
    }

    /**
     * Number of {@link SenderConnectionEvent} notifications dropped because
     * the bounded inbox was full. Non-zero means the user-supplied
     * {@link SenderConnectionListener} cannot keep up. Returns 0 if the
     * dispatcher has not been allocated yet.
     */
    public long getDroppedConnectionNotifications() {
        SenderConnectionDispatcher d = connectionDispatcher;
        return d == null ? 0L : d.getDroppedNotifications();
    }

    @TestOnly
    public SenderConnectionDispatcher getConnectionDispatcherForTesting() {
        return connectionDispatcher;
    }

    @TestOnly
    public CursorSendEngine getCursorEngineForTesting() {
        return cursorEngine;
    }

    @TestOnly
    public int getSentMaxSymbolIdForTesting() {
        return sentMaxSymbolId;
    }

    @TestOnly
    public boolean hasDeferredMessagesForTesting() {
        return hasDeferredMessages;
    }

    @TestOnly
    public boolean hasPendingRollbackForTesting() {
        return pendingRollbackAction != null;
    }

    /**
     * Fabricates the state a step-2 close failure leaves behind -- an
     * abandoned recycle parked at CLOSE_LOOP -- on a loop that is genuinely
     * closed, so the resume's re-close converges instantly instead of
     * depending on a real step-2 failure.
     * The loop reference is deliberately KEPT (the resume re-closes it), and
     * the ever-connected sticky is deliberately NOT carried here: a real
     * step-2 failure throws before the recycle reads it, so carrying it is
     * the resume's job.
     */
    @TestOnly
    public void forceCloseLoopAbandonForTesting() {
        if (cursorSendLoop == null) {
            throw new IllegalStateException("connect and publish first: the CLOSE_LOOP arm needs a loop");
        }
        cursorSendLoop.close();
        connected = false;
        recycleResume = RecycleResume.CLOSE_LOOP;
    }

    @TestOnly
    public void setResumeCommitFaultForTesting(Runnable fault) {
        this.resumeCommitFaultForTesting = fault;
    }

    @TestOnly
    public void setChunkPublishFaultForTesting(Runnable fault) {
        this.chunkPublishFaultForTesting = fault;
    }

    @TestOnly
    public void setBacklogNanoClockForTesting(LongSupplier backlogNanoClock) {
        this.backlogNanoClock = backlogNanoClock == null ? System::nanoTime : backlogNanoClock;
    }

    @TestOnly
    public void setNanoClockForTesting(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
    }

    /**
     * Background orphan-drainer pool, or {@code null} when
     * {@code drain_orphans} is off or no orphan slot was adopted.
     */
    @TestOnly
    public BackgroundDrainerPool getDrainerPoolForTesting() {
        return drainerPool;
    }

    @TestOnly
    public SenderErrorDispatcher getErrorDispatcherForTesting() {
        return errorDispatcher;
    }

    @TestOnly
    public Sender.InitialConnectMode getInitialConnectModeForTesting() {
        return initialConnectMode;
    }

    @TestOnly
    public SenderProgressDispatcher getProgressDispatcherForTesting() {
        return progressDispatcher;
    }

    @TestOnly
    public Runnable getSlotLockReleaseListenerForTesting() {
        return slotLockReleaseListener;
    }

    /**
     * Number of {@link SenderError} notifications dropped because the
     * bounded inbox was full. Non-zero means the user-supplied
     * {@link SenderErrorHandler} cannot keep up. Returns 0 if the error
     * dispatcher has not been allocated yet.
     */
    public long getDroppedErrorNotifications() {
        SenderErrorDispatcher d = errorDispatcher;
        return d == null ? 0L : d.getDroppedNotifications();
    }

    /** Returns the live byte budget the auto-flush path actually enforces. */
    @TestOnly
    public int getEffectiveAutoFlushBytes() {
        return effectiveAutoFlushBytes;
    }

    /**
     * The installed engine-rebuild factory, so a test can wrap the real one
     * (e.g. fault-inject the first rebuild and delegate afterwards) instead of
     * replacing it outright. {@code null} for a {@code connect()}-built sender.
     */
    @TestOnly
    public EngineRebuildFactory getEngineRebuildFactoryForTesting() {
        return engineRebuildFactory;
    }

    /**
     * Snapshot of the typed payload for the latched terminal server-rejection error,
     * or {@code null} if the I/O loop has not latched a server-rejection terminal
     * (initial state, or only a wire-level failure has been latched). Read-only —
     * intended for ops dashboards and post-mortem inspection.
     */
    public SenderError getLastTerminalError() {
        CursorWebSocketSendLoop l = cursorSendLoop;
        return l == null ? null : l.getLastTerminalServerError();
    }

    /**
     * Registers a symbol value in the global dictionary and returns its global ID.
     * Called from {@link QwpTableBuffer.ColumnBuffer#addSymbol(CharSequence)}.
     *
     * @param symbol the symbol value to register
     * @return the global symbol ID
     */
    public int getOrAddGlobalSymbol(CharSequence symbol) {
        int sizeBefore = globalSymbolDictionary.size();
        int globalId = globalSymbolDictionary.getOrAddSymbol(symbol);
        if (globalId >= sizeBefore) {
            // A new entry: the batch's next frame carries it in the dictionary
            // section ([len varint][utf8]), which the column bytes behind
            // pendingBytes do not count. Without this a batch of new long symbols
            // could pass the byte trigger and still outgrow the frame cap.
            int len = NativeBufferWriter.utf8Length(symbol);
            pendingSymbolDictBytes += NativeBufferWriter.varintSize(len) + len;
        }
        if (globalId > currentBatchMaxSymbolId) {
            currentBatchMaxSymbolId = globalId;
        }
        return globalId;
    }

    /**
     * Running tally the row builder maintains so auto-flush thresholds can be
     * evaluated without re-walking every table per row. Exposed for tests
     * that compare this incremental counter against a ground-truth walk.
     */
    @TestOnly
    public long getPendingBytes() {
        return pendingBytes;
    }

    /**
     * Live view of the producer's global symbol dictionary, so tests can drive
     * the dictionary to the protocol cap without pushing a million rows through
     * the row API. Producer-thread only, like every dictionary access.
     */
    @TestOnly
    public GlobalSymbolDictionary getGlobalSymbolDictionaryForTest() {
        return globalSymbolDictionary;
    }

    /**
     * Snapshot of the producer's symbol prefix whose persisted-dictionary chunks
     * have committed. The persisted size advances only after the chunk CRC and
     * payload have been written, so this observes the write-ahead boundary without
     * reopening the live mmap-backed dictionary (which would attempt recovery-tail
     * truncation and is not supported while the producer owns the file on Windows).
     * Returns {@code null} in memory mode or when the persisted dictionary is
     * unavailable.
     */
    @TestOnly
    public ObjList<String> getPersistedSymbolsForTest() {
        CursorSendEngine engine = cursorEngine;
        if (engine == null) {
            return null;
        }
        PersistedSymbolDict persisted = engine.getPersistedSymbolDict();
        if (persisted == null) {
            return null;
        }
        int persistedSize = persisted.size();
        int globalSize = globalSymbolDictionary.size();
        if (persistedSize > globalSize) {
            throw new IllegalStateException("persisted symbol dictionary exceeds producer dictionary"
                    + " [persisted=" + persistedSize + ", producer=" + globalSize + ']');
        }
        ObjList<String> snapshot = new ObjList<>(persistedSize);
        for (int i = 0; i < persistedSize; i++) {
            snapshot.add(globalSymbolDictionary.getSymbol(i));
        }
        return snapshot;
    }

    /**
     * Server-advertised cap on the per-batch raw byte size. Zero before the
     * first connect; updated by every successful reconnect via
     * {@link #applyServerBatchSizeLimit(int)}.
     */
    @TestOnly
    public int getServerMaxBatchSize() {
        return serverMaxBatchSize;
    }

    /**
     * The server's per-table {@code qwp.max.uncommitted.rows} from the last
     * foreground handshake ({@code X-QWP-Max-Uncommitted-Rows}), or 0 when the
     * server did not advertise it.
     */
    public long getServerMaxUncommittedRows() {
        return serverMaxUncommittedRows;
    }

    /**
     * True when the server of the last foreground handshake confirmed QWP
     * rollback support, so {@link #rollback()} can discard frames already sent.
     */
    public boolean isServerRollbackEnabled() {
        return serverRollbackEnabled;
    }

    /**
     * True in strict transactional mode; see {@link #setStrictTransactional(boolean)}.
     */
    public boolean isStrictTransactional() {
        return strictTransactional;
    }

    /**
     * True in transactional mode (strict or not); see {@link #setTransactional(boolean)}.
     */
    public boolean isTransactional() {
        return transactional;
    }

    /** Resolved value of {@code symbol_dict_reset_max_wait_millis}. */
    @TestOnly
    public long getSymbolDictResetMaxWaitMillis() {
        return resetMaxWaitMillis;
    }

    /** Resolved value of {@code symbol_dict_reset_threshold}. */
    @TestOnly
    public int getSymbolDictResetThreshold() {
        return resetThresholdSymbols;
    }

    /**
     * The current re-arm floor: 0 before the first swap, then
     * {@code min(2 x dictSizeAtSwap, MAX_SYMBOL_DICTIONARY_SIZE / 2)}.
     */
    @TestOnly
    public int getResetFloorSymbolsForTesting() {
        return resetFloorSymbols;
    }

    @TestOnly
    public QwpTableBuffer getTableBuffer(String tableName) {
        QwpTableBuffer buffer = tableBuffers.get(tableName);
        if (buffer == null) {
            buffer = newTableBuffer(tableName);
        }
        currentTableBuffer = buffer;
        currentTableBufferSnapshotBytes = buffer.getBufferedBytes();
        currentTableName = tableName;
        invalidateRowContract();
        return buffer;
    }

    /**
     * Test seam over {@link #hasDynamicCredential()}: whether this sender's configured
     * credential is re-derived per handshake (an {@code httpTokenProvider}) rather than
     * captured once (an {@code httpToken} or {@code httpUsernamePassword}).
     * <p>
     * The tag is set by the builder, several classes away from the orphan drainer whose
     * terminal policy consumes it, and a mis-tag is silent at build time. Tagging a
     * rotating credential as fixed makes the first {@code 401} of an orphan drain drop a
     * {@code .failed} sentinel that nothing in production clears -- replayable rows
     * abandoned for good over a token the next pull would have refreshed. Hence a seam a
     * test can assert on a real, built sender.
     */
    @TestOnly
    public boolean isCredentialDynamic() {
        return hasDynamicCredential();
    }

    /**
     * Whether this sender is still in delta-encoded mode. Flips to {@code false}
     * for the rest of this epoch once {@link #disableDeltaDict} fires (a
     * persisted-dictionary write failure, including a recognised mmap access
     * fault) -- every later flush this epoch then ships full self-sufficient
     * frames instead. A symbol-dictionary recycle re-derives this from the
     * fresh engine.
     */
    @TestOnly
    public boolean isDeltaDictEnabledForTest() {
        return deltaDictEnabled;
    }

    /**
     * Whether the symbol-dictionary recycle is currently armed. Set by
     * {@link #armIfEligible()} at the tail of every flush (and immediately by
     * {@link #resetSymbolDictionary()} when no row or flush is in progress).
     */
    public boolean isResetArmed() {
        return resetArmed;
    }

    /** Resolved value of {@code symbol_dict_reset}. */
    @TestOnly
    public boolean isSymbolDictResetEnabled() {
        return resetEnabled;
    }

    /** Current value of {@link #fsnEpochBase}. */
    @TestOnly
    public long getFsnEpochBaseForTesting() {
        return fsnEpochBase;
    }

    /**
     * Number of symbol-dictionary recycles this sender has completed. Advances
     * by one at step 6 of {@link #recycleForDictReset()}, the instant the swap
     * commits to the new epoch -- after the engine rebuild (step 4) has
     * already succeeded, so a step-4 rebuild failure -- which abandons the
     * recycle to be resumed by a later send -- leaves this counter
     * un-bumped, while a later step-7 reconnect failure (which cannot
     * latch: the swap already committed by then) still leaves this
     * incremented. Unlike the per-send-loop
     * {@code getTotal*} counters, it is scoped to the sender's whole lifetime
     * and never resets. volatile: a concurrent read sees the latest write the
     * producer thread completed; there is no atomicity between this counter
     * and {@link #getSymbolDictResetStarvationTimeouts()}.
     */
    public long getSymbolDictEpoch() {
        return symbolDictEpoch;
    }

    /**
     * Number of times {@link #maybeBlockForStarvedReset()} has timed out
     * without the backlog draining. 0 until the first such timeout. volatile,
     * written only from the producer thread inside
     * {@link #maybeBlockForStarvedReset()}: same thread-safety caveat as
     * {@link #getSymbolDictEpoch()} -- a concurrent read sees the latest
     * completed write, with no atomicity across the two counters.
     * <p>
     * The wait runs at most once per armed window, so this advances by at
     * most one per recycle that had to be forced: a count that keeps growing
     * while {@link #getSymbolDictEpoch()} keeps advancing means recycles are
     * completing, but each one first had to pause the producer; a count that
     * stops growing while {@link #isResetArmed()} stays {@code true} and the
     * epoch does not advance means either that the one wait this armed window
     * gets has already timed out and the recycle now depends on a row start
     * finding the backlog drained on its own, or that the sender is between
     * connections (the barrier skips the wait while the I/O loop is
     * reconnecting). At {@code symbol_dict_reset_max_wait_millis=0}
     * the wait never runs and this counter is structurally 0, so 0 does NOT
     * mean "no starvation" -- sample {@link #isResetArmed()} alongside
     * {@link #getSymbolDictEpoch()} instead.
     */
    public long getSymbolDictResetStarvationTimeouts() {
        return symbolDictResetStarvationTimeouts;
    }

    /**
     * Test-only entry point for {@link #rollFsnEpochBase}, the same private
     * roll the symbol-dict recycle swap calls in production once the engine
     * rebuild has committed. See that method's precondition: {@code cursorSendLoop}
     * must be {@code null} -- roll before the sender's first connect (e.g. via
     * {@link #createForTesting}), never on an already-connected sender.
     */
    @TestOnly
    public void rollFsnEpochBaseForTesting(long lastPublishedFsn) {
        rollFsnEpochBase(lastPublishedFsn);
    }

    /**
     * Advances {@link #fsnEpochBase} past every FSN handed out under the
     * epoch that just ended. {@code lastPublishedFsn} is the highest raw FSN
     * the outgoing cursor engine ever published ({@code -1} if it published
     * nothing), so the next raw FSN the fresh engine hands out --
     * {@code 0} -- maps to external {@code lastPublishedFsn + 1 + 0}, one
     * past the last external FSN this sender ever reported.
     * <p>
     * <b>Precondition: {@code cursorSendLoop} must be {@code null}.</b> A live loop's
     * {@code externalFsnBase} is a construction-time snapshot -- it is never updated
     * on an already-built loop -- so rolling while one is attached would silently
     * desynchronize the two: {@link #getAckedFsn()} / {@link #flushAndGetSequence()}
     * would report post-roll values while every {@code SenderProgressHandler} advance
     * and {@link SenderError} span the loop emits would stay pinned at pre-roll
     * values. The recycle swap must call this strictly between tearing the old loop
     * down and constructing the new one.
     */
    private void rollFsnEpochBase(long lastPublishedFsn) {
        if (cursorSendLoop != null) {
            throw new IllegalStateException("rollFsnEpochBase must run while cursorSendLoop"
                    + " is null -- the loop's externalFsnBase is a construction-time snapshot,"
                    + " never updated on a live loop; roll strictly between tearing the old"
                    + " loop down and building the new one");
        }
        fsnEpochBase += lastPublishedFsn + 1L;
    }

    /**
     * Total binary frames whose ACKs have been received and applied since this
     * sender started. Sender-lifetime: carried across symbol-dictionary
     * recycles (the rebuilt I/O loop adopts the same counters) and retained
     * after {@link #close()}.
     */
    public long getTotalAcks() {
        return counters.acks.get();
    }

    /**
     * Cumulative count of background orphan-slot drainers that exited
     * by dropping a {@code .failed} sentinel since this sender started.
     * Returns 0 when {@code drain_orphans} is disabled or no orphan
     * slots were discovered at startup.
     */
    public long getTotalBackgroundDrainersFailed() {
        BackgroundDrainerPool pool = drainerPool;
        return pool == null ? 0L : pool.getTotalFailed();
    }

    /**
     * Cumulative count of background orphan-slot drainers that drained
     * their slot fully and exited cleanly since this sender started.
     * Returns 0 when {@code drain_orphans} is disabled or no orphan
     * slots were discovered at startup.
     */
    public long getTotalBackgroundDrainersSucceeded() {
        BackgroundDrainerPool pool = drainerPool;
        return pool == null ? 0L : pool.getTotalSucceeded();
    }

    /**
     * Cumulative number of times {@code appendBlocking} hit a full engine
     * ring and parked waiting for the segment manager or the wire to free
     * space, since this sender started. One increment per blocking call, not
     * per spin. Sender-lifetime: carried across symbol-dictionary recycles
     * (every attached engine adopts the same counters) and retained after
     * {@link #close()}, where it used to read 0 once the engine was released.
     */
    public long getTotalBackpressureStalls() {
        return counters.backpressureStalls.get();
    }

    /**
     * Number of {@link SenderConnectionEvent} notifications delivered to the
     * user listener since this sender started. Counts every delivery attempt,
     * including those where the listener threw.
     */
    public long getTotalConnectionEventsDelivered() {
        SenderConnectionDispatcher d = connectionDispatcher;
        return d == null ? 0L : d.getTotalDelivered();
    }

    /**
     * Number of {@link SenderError} notifications delivered to the user
     * handler since this sender started. Counts every delivery attempt,
     * including those where the handler threw. Returns 0 if the error
     * dispatcher has not been allocated yet.
     */
    public long getTotalErrorNotificationsDelivered() {
        SenderErrorDispatcher d = errorDispatcher;
        return d == null ? 0L : d.getTotalDelivered();
    }

    /**
     * Count of frames re-sent during post-reconnect catch-up windows since
     * this sender started. Zero in steady state; a sustained nonzero rate
     * signals flapping where every reconnect replays meaningful work.
     * A frame counts as replayed only if an earlier send completed successfully.
     * Failed batch flushes do not count, even if some bytes were written.
     * Sender-lifetime: carried across symbol-dictionary recycles and retained
     * after {@link #close()}.
     */
    public long getTotalFramesReplayed() {
        return counters.framesReplayed.get();
    }

    /**
     * Binary frames the cursor I/O loop has successfully sent since this
     * sender started, replays included. A batch contributes only when its
     * entire flush succeeds; failed flushes contribute no frames, even if
     * some bytes were written. Sender-lifetime: carried across
     * symbol-dictionary recycles and retained after {@link #close()}.
     */
    public long getTotalFramesSent() {
        return counters.framesSent.get();
    }

    /**
     * Number of reconnect attempts the cursor I/O loop has issued since this
     * sender started -- succeeded plus failed. Diverges from
     * {@link #getTotalReconnectsSucceeded} when the server is flapping.
     * Sender-lifetime: carried across symbol-dictionary recycles and retained
     * after {@link #close()}. A recycle's own reconnect runs on the I/O loop's
     * asynchronous connect path, whose first attempt counts here, so every
     * completed recycle adds at least one even with no outage.
     */
    public long getTotalReconnectAttempts() {
        return counters.reconnectAttempts.get();
    }

    /**
     * Number of successful reconnects since this sender started.
     * Sender-lifetime: carried across symbol-dictionary recycles and retained
     * after {@link #close()}. A recycle's own reconnect counts as one, so every
     * completed recycle adds at least one even with no outage.
     */
    public long getTotalReconnectsSucceeded() {
        return counters.reconnects.get();
    }

    /**
     * Errors the I/O loop has observed since this sender started (retriable
     * and terminal combined). Sender-lifetime: carried across symbol-dictionary
     * recycles and retained after {@link #close()}.
     */
    public long getTotalServerErrors() {
        return counters.serverErrors.get();
    }

    /**
     * Rows of the open transaction the sender already committed because the
     * transaction outgrew the client buffer (see {@link #setTransactional}); 0
     * when it did not.
     */
    @TestOnly
    public long getTxnRowsCommittedInPartsForTesting() {
        return txnRowsCommittedInParts;
    }

    /**
     * Adds an INT column value to the current row.
     *
     * @param columnName the column name
     * @param value      the int value
     * @return this sender for method chaining
     */
    public QwpWebSocketSender intColumn(CharSequence columnName, int value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.intColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_INT, true);
            if (col != null) {
                col.addInt(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Adds an IPv4 column value to the current row, as a packed 32-bit address
     * in host byte order (e.g. 192.168.1.1 -> 0xC0A80101).
     * <p>
     * Use {@link Numbers#parseIPv4(CharSequence)} to parse a dotted-quad string,
     * or call {@link #ipv4Column(CharSequence, CharSequence)}. Per QuestDB
     * convention, the address 0.0.0.0 maps to IPv4 NULL on read, regardless of
     * whether the row was marked null on the wire.
     *
     * @param columnName the column name
     * @param address    the packed IPv4 address
     * @return this sender for method chaining
     */
    @Override
    public QwpWebSocketSender ipv4Column(CharSequence columnName, int address) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.ipv4Column(columnName, address);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_IPv4, true);
            if (col != null) {
                col.addIPv4(address);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Adds an IPv4 column value from a dotted-quad string (e.g. "192.168.1.1").
     * <p>
     * NULL handling on this overload is stricter than the underlying
     * {@link Numbers#parseIPv4(CharSequence)} contract:
     * <ul>
     *   <li>A {@code null} reference is a no-op: the column is skipped for
     *       this row and gets null-padded on commit (same shape as
     *       omitting the setter entirely).</li>
     *   <li>The literal string {@code "null"} (case-insensitive) is
     *       rejected with {@link LineSenderException}, even though
     *       {@code parseIPv4} would coerce it to the IPv4 NULL sentinel.</li>
     *   <li>The dotted-quad {@code "0.0.0.0"} is rejected for the same
     *       reason: its bit pattern is the IPv4 NULL sentinel and the
     *       value would silently round-trip as SQL NULL on read.</li>
     * </ul>
     * Pass a null reference (or omit the setter) when you want to mark a
     * row null; otherwise pass a real dotted-quad address.
     *
     * @param columnName the column name
     * @param address    dotted-quad IPv4 address; null reference is treated
     *                   as "skip this column for the current row"
     * @return this sender for method chaining
     * @throws LineSenderException if the address fails to parse, equals
     *                             {@code "null"} (case-insensitive), or
     *                             equals {@code "0.0.0.0"}
     */
    @Override
    public QwpWebSocketSender ipv4Column(CharSequence columnName, CharSequence address) {
        checkNotClosed();
        if (address == null) {
            return this;
        }
        checkTableSelected();
        final int packed;
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.ipv4Column(columnName, address);
                return this;
            }
            if (Chars.equalsIgnoreCase("null", address) || Chars.equals("0.0.0.0", address)) {
                throw new LineSenderException(
                        "invalid IPv4 address: NULL sentinel inputs are rejected"
                                + "; pass a null reference or omit the setter to mark the row null [address=")
                        .put(address).put(']');
            }
            try {
                packed = Numbers.parseIPv4(address);
            } catch (NumericException e) {
                throw new LineSenderException("invalid IPv4 address: ").put(address);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return ipv4Column(columnName, packed);
    }

    /**
     * Adds a LONG256 column value to the current row.
     * <p>
     * In schema-aware mode, setting all four limbs to {@link Long#MIN_VALUE}
     * writes SQL NULL. Any other limb combination, including a partial match,
     * is a value. Legacy mode preserves its existing behavior: the four limbs
     * are emitted as native LONG256 wire data and server-side null/conversion
     * handling applies.
     *
     * @param columnName the column name
     * @param l0         the least significant 64 bits
     * @param l1         the second 64 bits
     * @param l2         the third 64 bits
     * @param l3         the most significant 64 bits
     * @return this sender for method chaining
     */
    @Override
    public QwpWebSocketSender long256Column(CharSequence columnName, long l0, long l1, long l2, long l3) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.long256Column(columnName, l0, l1, l2, l3);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_LONG256, true);
            if (col != null) {
                col.addLong256(l0, l1, l2, l3);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender longArray(@NotNull CharSequence name, long[] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.unsupportedColumn(name, "LONG_ARRAY");
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_LONG_ARRAY, true);
            if (col != null) {
                col.addLongArray(values);
            }
        } catch (RuntimeException | Error e) {
            // LONG_ARRAY is unimplemented; a schema refresh cannot make it valid.
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender longArray(@NotNull CharSequence name, long[][] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.unsupportedColumn(name, "LONG_ARRAY");
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_LONG_ARRAY, true);
            if (col != null) {
                col.addLongArray(values);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender longArray(@NotNull CharSequence name, long[][][] values) {
        checkNotClosed();
        if (values == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.unsupportedColumn(name, "LONG_ARRAY");
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_LONG_ARRAY, true);
            if (col != null) {
                col.addLongArray(values);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public Sender longArray(@NotNull CharSequence name, LongArray array) {
        checkNotClosed();
        if (array == null) return this;
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.unsupportedColumn(name, "LONG_ARRAY");
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(name, QwpConstants.TYPE_LONG_ARRAY, true);
            if (col != null) {
                col.addLongArray(array);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender longColumn(CharSequence columnName, long value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.longColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_LONG, true);
            if (col != null) {
                col.addLong(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Returns a {@link CursorWebSocketSendLoop.ReconnectFactory} that, on each
     * call, performs the multi-endpoint walk and returns a freshly connected
     * {@link WebSocketClient}. Each factory holds private "previously-bound
     * endpoint" state for mid-stream-failure attribution; the host tracker
     * itself is shared across factories.
     */
    public CursorWebSocketSendLoop.ReconnectFactory newReconnectFactory() {
        return new ReconnectSupplier();
    }

    /**
     * Test seam: a BACKGROUND reconnect factory identical to the ones
     * {@link #startOrphanDrainers} hands to orphan drainers (abort gate =
     * the supplied stop flag, {@code isBackground()=true}), so tests can
     * exercise the background side of the connect-walk lock policy (see
     * {@link #buildAndConnect}) without reflection.
     */
    @TestOnly
    public CursorWebSocketSendLoop.ReconnectFactory newBackgroundReconnectFactory(
            java.util.function.BooleanSupplier stopFlag
    ) {
        return new ReconnectSupplier(stopFlag, "drainer stop requested during connect");
    }

    /**
     * Test seam: installs the per-attempt WebSocket client factory override
     * consulted by {@code newWebSocketClient()} inside the connect walk.
     * Production code never sets it.
     */
    @TestOnly
    public void setClientFactoryOverride(java.util.function.Supplier<WebSocketClient> factory) {
        this.clientFactoryOverride = factory;
    }

    @TestOnly
    public void setClientForTesting(WebSocketClient client) {
        this.client = client;
    }

    @TestOnly
    public void setClosedForTesting(boolean isClosed) {
        this.closed = isClosed;
    }

    /**
     * Installs a one-shot test witness that close-time drain invokes after it
     * observes a real unacknowledged target and before it starts waiting.
     * Production code never sets it.
     */
    @TestOnly
    public void setCloseDrainWaitingHook(Runnable hook) {
        this.closeDrainWaitingHook = hook;
    }

    /**
     * Installs a one-shot test witness that {@link #close()} invokes after it
     * publishes the closed-state transition and before it starts drain or
     * teardown work. Production code never sets it.
     */
    @TestOnly
    public void setCloseStartedHook(Runnable hook) {
        this.closeStartedHook = hook;
    }

    /**
     * Discards the rows buffered since the last flush, like before. In
     * transactional mode it also discards the open transaction's frames already
     * sent, as {@link #rollback()} does, without waiting for the server. The
     * exception is a transaction=on transaction on a sender whose last handshake
     * was with a server without QWP rollback support: it keeps the frames already
     * sent, and the next flush or close commits them, as before rollback existed;
     * call {@link #rollback()} to discard them. A transaction that sent no frames
     * yet ends on any server, so the next row starts a new one, also after the
     * client buffer refused a row of a strict transaction. If publishing the
     * rollback frame fails (for example because the store-and-forward buffer is
     * full), buffered rows have already been discarded and the rollback stays
     * pending so no later operation can commit the discarded frames.
     */
    @Override
    public void reset() {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        discardSchemaStateOfAllTables();
        if (pendingRollbackAction == null) {
            discardPendingRows();
            if (!hasDeferredMessages) {
                // No frame of the open transaction was sent, so there is nothing to roll
                // back: end the transaction as rollback() does. That also clears the
                // refusal a strict auto-flush latches when the client buffer cannot hold
                // it, which would otherwise refuse every later row.
                clearTransactionState();
            } else if (transactional) {
                if (strictTransactional || !isServerRollbackDeclined) {
                    pendingRollbackAction = "reset()";
                } else if (!isResetRollbackWarned) {
                    isResetRollbackWarned = true;
                    LOG.warn("reset() discarded the rows not yet sent, but the server does not support QWP "
                            + "rollback, so the open transaction's rows already sent stay on the server and the "
                            + "next flush() or close() commits them. Call rollback() to discard them; on such a "
                            + "server it closes the connection that holds them");
                }
            }
        }
        checkConnectionError();
        checkRecycleFailure();
        completePendingRollback();
    }

    /**
     * Discards the open transaction: the rows buffered since the last flush,
     * and the transaction's frames already sent. Without an open transaction this
     * only discards the buffered rows.
     * <p>
     * Like {@link #flush()}, it hands the rollback frame to store-and-forward and
     * returns without waiting for the server, so a server outage makes it fail
     * only when the store-and-forward buffer is full, as it would a flush. If
     * publishing the rollback frame fails, the buffered rows have already been
     * discarded and the rollback remains pending: retrying {@code rollback()}, or
     * the next {@link #table(CharSequence)}, {@link #flush()}, {@link #drain(long)},
     * {@link #reset()}, or {@link #close()} call, publishes the rollback frame
     * ahead of any later work (or throws again while the buffer stays full), so
     * nothing sent later can commit the discarded rows. The frame goes out behind
     * the transaction's frames and ahead of anything sent later, on every
     * connection and after a restart. A server that supports QWP rollback discards
     * them on the frame. A server without that support never receives it: the
     * sender closes the connection that holds the rows instead, which makes the
     * server discard them, and reconnects. Call {@link #drain(long)} to wait until
     * the rows are discarded.
     * <p>
     * A transaction=on transaction that already committed in parts, at the
     * client buffer or the server's {@code qwp.max.uncommitted.rows}, keeps the
     * parts it committed; this discards only the rest.
     */
    @Override
    public void rollback() {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        if (pendingRollbackAction == null) {
            discardPendingRows();
            if (hasDeferredMessages) {
                pendingRollbackAction = "rollback()";
            } else {
                clearTransactionState();
            }
        }
        checkConnectionError();
        checkRecycleFailure();
        completePendingRollback();
    }

    /**
     * Pool hook for a strict-mode lease being returned: discards what the
     * borrower left uncommitted, like {@link #rollback()}, so the next borrower
     * starts with no open transaction. Like rollback() it does not wait for the
     * server, and the pool keeps the sender for the next borrower.
     */
    public void discardTransactionForReuse() {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        if (pendingRollbackAction == null) {
            warnDiscardedTransaction("returning the sender to the pool");
            discardPendingRows();
            if (hasDeferredMessages) {
                pendingRollbackAction = "returning the sender to the pool";
            } else {
                clearTransactionState();
            }
        }
        checkConnectionError();
        checkRecycleFailure();
        completePendingRollback();
    }

    private void discardPendingRows() {
        // Reset only tables with pending rows and any table with an in-progress row,
        // rather than walking every table the sender has ever written.
        for (int i = 0, n = pendingTables.size(); i < n; i++) {
            QwpTableBuffer buf = pendingTables.getQuick(i);
            discardTableRows(buf);
            buf.setListedPending(false);
        }
        pendingTables.setPos(0);
        if (currentTableBuffer != null && currentTableBuffer.hasInProgressRow()) {
            discardTableRows(currentTableBuffer);
        }
        // Drop the batch's symbol watermark along with the rows that raised it. A
        // later flush encodes the delta section as
        // [sentMaxSymbolId+1 .. currentBatchMaxSymbolId], so a watermark left behind
        // by the discarded batch keeps re-encoding that batch's symbols: a single-row
        // batch after reset() would still carry the whole abandoned range and hit the
        // very cap rejection reset() is documented to clear, leaving the sender unable
        // to flush anything at all. -1 is the same value resetTableBuffersAfterFlush
        // leaves behind after a successful flush, and sendCommitMessage already reads
        // it as an empty delta.
        currentBatchMaxSymbolId = -1;
        reclaimUnsentSymbolIds();
        pendingBytes = 0;
        pendingSymbolDictBytes = 0;
        pendingRowCount = 0;
        firstPendingRowTimeNanos = 0;
        currentTableBuffer = null;
        currentTableBufferSnapshotBytes = 0;
        currentTableName = null;
        cachedTimestampColumn = null;
        cachedTimestampNanosColumn = null;
        invalidateRowContract();
    }

    /**
     * Discards the rows of a table buffer together with the schema state they left
     * behind: a schema-bound buffer drops the columns they inferred, and the table
     * keeps no consulted mark or pending schema refresh they set.
     */
    private static void discardTableRows(QwpTableBuffer buf) {
        if (buf.getSchemaBinding() != null) {
            buf.clear();
        } else {
            buf.reset();
        }
        QwpSchemaFreshness freshness = buf.getSchemaFreshness();
        freshness.clearConsulted();
        freshness.clearPendingSchemaRefresh();
    }

    /**
     * reset(): beyond the tables whose rows it discarded, every schema-bound buffer
     * drops its columns and every table its consulted mark and pending schema refresh.
     */
    private void discardSchemaStateOfAllTables() {
        ObjList<CharSequence> keys = tableBuffers.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            QwpTableBuffer buf = tableBuffers.get(keys.getQuick(i));
            if (buf != null) {
                if (buf.getSchemaBinding() != null) {
                    buf.clear();
                }
                QwpSchemaFreshness freshness = buf.getSchemaFreshness();
                freshness.clearConsulted();
                freshness.clearPendingSchemaRefresh();
            }
        }
    }

    /**
     * Completes a pending rollback of the open transaction: publishes the
     * rollback frame behind its frames and ends it, without waiting for the
     * server.
     * <p>
     * No wait is needed to keep the rolled-back frames from ever committing. The
     * store-and-forward log orders the rollback frame ahead of every frame
     * published later, and every connection replays the log in that order, so a
     * server that receives a later commit has rolled the transaction back first.
     * Only a server that does not support rollback could commit them: it would
     * read the frame as an empty deferred frame. The producer cannot tell which
     * server the frame reaches -- it may publish it before the first connection,
     * during an outage, or while connected to such a server -- so it publishes it
     * regardless, and the I/O loop decides per connection. It never sends the
     * frame to such a server; it discards the transaction by closing that
     * connection instead (see {@code CursorWebSocketSendLoop.retireRollbackFrame}).
     * The same holds for frames replayed after a restart or by a background
     * drainer, which use the same loop.
     * <p>
     * The rows a transaction=on transaction committed in parts stay committed;
     * {@link #pendingRollbackAction} names the call in the warning that says so.
     */
    private void completePendingRollback() {
        completePendingRollback(true, true);
    }

    private void completePendingRollback(boolean isBlocking, boolean isAdvancingCommitBoundary) {
        if (pendingRollbackAction == null) {
            return;
        }
        String action = pendingRollbackAction;
        if (hasDeferredMessages) {
            long committedRows = txnRowsCommittedInParts;
            if (publishRollbackFrame(isBlocking)) {
                if (isAdvancingCommitBoundary) {
                    // The rollback frame gets an OK ack covering the transaction's frames, or the
                    // I/O loop acknowledges it when it discards the transaction itself, so
                    // close-time drains may wait for it like for a commit.
                    lastCommitBoundaryFsn = cursorEngine.publishedFsn();
                }
                clearTransactionState();
            }
            pendingRollbackAction = null;
            warnRollbackCommittedInParts(action, committedRows);
        } else {
            clearTransactionState();
            pendingRollbackAction = null;
        }
    }

    /**
     * Publishes the rollback control frame behind an open transaction's frames
     * or a recovered orphan deferred tail: a bare header the server answers by
     * rolling back every row this connection holds uncommitted. Sent on the
     * wire only to a server that confirmed X-QWP-Rollback.
     *
     * @param isBlocking when {@code false}, returns {@code false} without waiting for
     *                   ACK-driven trim if the ring is at its segment cap or a pending
     *                   periodic durability barrier / in-flight prefetch times out
     * @return {@code true} if the rollback frame was appended to the ring
     */
    private boolean publishRollbackFrame(boolean isBlocking) {
        int messageSize = encoder.encodeRollbackMessage();
        QwpBufferWriter buffer = encoder.getBuffer();
        ensureActiveBufferReady();
        activeBuffer.ensureCapacity(messageSize);
        activeBuffer.write(buffer.getBufferPtr(), messageSize);
        activeBuffer.incrementRowCount();
        return sealAndSwapBuffer(isBlocking);
    }

    private static void warnRollbackCommittedInParts(String action, long committedRows) {
        if (committedRows > 0) {
            LOG.warn("{} discarded the rows of the open transaction sent since the sender last committed part of "
                    + "it, but the {} rows it committed when the transaction outgrew the client buffer stay "
                    + "committed", action, committedRows);
        }
    }

    /**
     * Advisory request to start a fresh symbol-dictionary epoch. Sets
     * {@link #manualResetRequested}; if no flush is in flight
     * ({@code pendingRowCount == 0} -- a first row may still be under
     * construction; arming is harmless there because the recycle trigger
     * itself refuses to run mid-row), re-evaluates arming immediately so a
     * caller that requests a reset between batches does not have to wait for
     * a later flush to observe {@code isResetArmed()}. A request made
     * mid-batch is picked up by the next
     * {@code resetTableBuffersAfterFlush} instead.
     * <p>
     * A permanent no-op while {@code symbol_dict_reset} is off: arming gates
     * on that knob, so a sender configured with the recycle disabled never
     * acts on the request, however many times it is made. The request is
     * likewise a permanent no-op on senders that cannot recycle -- ones
     * without an engine rebuild factory (every {@code connect()}-built
     * sender until one is installed) or running on an engine they do not
     * own -- which never arm. A sender whose slot's logical lock cannot be
     * taken (see {@link #setEngineRebuildFactory(EngineRebuildFactory)})
     * arms once, finds that out when the recycle first tries to take the
     * lock, and never arms again.
     */
    @Override
    public void resetSymbolDictionary() {
        checkNotClosed();
        manualResetRequested = true;
        if (pendingRowCount == 0) {
            armIfEligible();
        }
    }

    /**
     * Register an async listener for connection-state transitions: initial
     * connect, primary failover, endpoint attempt failures, the full address
     * list being unreachable, and terminal auth/budget rejections.
     * <p>
     * May be called either before or after {@code connect()} -- when called
     * after, the change propagates to the live dispatcher and takes effect on
     * the next delivery. Pass {@code null} to revert to the loud-not-silent
     * default.
     * <p>
     * The listener is invoked on a dedicated daemon dispatcher thread, never
     * on the I/O thread or the producer thread; slow listeners cannot stall
     * publishing or reconnect. See {@link SenderConnectionListener} for the
     * full delivery contract.
     */
    @TestOnly
    public void setConnectedForTest(boolean connected) {
        this.connected = connected;
    }

    public void setDeferCommit(boolean enabled) {
        this.deferCommit = enabled;
    }

    public void setConnectionListener(SenderConnectionListener listener) {
        SenderConnectionListener effective = listener != null ? listener : DefaultSenderConnectionListener.INSTANCE;
        this.connectionListener = effective;
        SenderConnectionDispatcher d = connectionDispatcher;
        if (d != null) {
            d.setListener(effective);
        }
    }

    /**
     * Configure the bounded inbox capacity used by the connection-event
     * dispatcher. Must be called before {@code connect()}; later changes have
     * no effect.
     */
    public void setConnectionListenerInboxCapacity(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("connectionListenerInboxCapacity must be >= 1, was " + capacity);
        }
        this.connectionListenerInboxCapacity = capacity;
    }

    /**
     * Attach a {@link CursorSendEngine} for store-and-forward. Must be called
     * before the first send. Once a non-null engine has been attached, it
     * cannot be replaced or detached. Ownership of a rejected engine remains
     * with the caller.
     */
    public void setCursorEngine(CursorSendEngine engine, boolean takeOwnership) {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        if (connected) {
            throw new LineSenderException(
                    "setCursorEngine must be called before the first send");
        }
        if (cursorEngine != null) {
            throw new LineSenderException("CursorSendEngine is already attached");
        }
        if (engine != null) {
            engine.setAckStateListener(ackWaiters::signal);
        }
        this.cursorEngine = engine;
        this.ownsCursorEngine = takeOwnership && engine != null;
        // Delta encoding is available in memory-mode (in-process catch-up) and in
        // file-mode when the persisted dictionary opened (recovery / orphan-drain
        // rebuild the dictionary from it). Otherwise fall back to full self-
        // sufficient frames. See CursorSendEngine.isDeltaDictEnabled.
        this.deltaDictEnabled = engine != null && engine.isDeltaDictEnabled();
        // Recovery: repopulate the producer's global dictionary from the slot's
        // persisted dictionary so newly ingested symbols continue from the
        // recovered ids (rather than colliding with them at 0), and the delta
        // baseline resumes where the crashed session left off.
        // NOT gated on deltaDictEnabled. That flag is false exactly when the slot's dictionary
        // failed to open -- which is precisely when the frames on disk are the only surviving
        // copy of the symbols and the rebuild matters most. Gating the seed on it made the
        // rebuild dead code for the very case it was written for.
        if (engine != null && engine.wasRecoveredFromDisk()) {
            seedGlobalDictionaryFromPersisted(engine.getPersistedSymbolDict());
        }
        if (engine != null) {
            engine.adoptCounters(counters);
            engine.setSlotLockReleaseListener(this::onSlotLockReleased);
        }
        // The segment size bounds every frame; re-size the byte trigger for it.
        recomputeFrameBudget();
    }

    /**
     * Injects a loop for tests. Deliberately does NOT adopt the sender's
     * counters: callers start the loop before injecting it, which
     * {@link CursorWebSocketSendLoop#adoptCounters} refuses, and none of them
     * reads a {@code getTotal*} accessor -- the sender-side counters simply
     * never see this loop's counts.
     */
    @TestOnly
    public void setCursorSendLoopForTesting(CursorWebSocketSendLoop loop) {
        cursorSendLoop = loop;
        loop.setAckProgressListener(ackWaiters::signal);
        if (connectionDispatcher == null) {
            connectionDispatcher = new SenderConnectionDispatcher(
                    connectionListener, connectionListenerInboxCapacity);
        }
        if (errorDispatcher == null) {
            errorDispatcher = new SenderErrorDispatcher(errorHandler, errorInboxCapacity);
        }
        if (progressDispatcher == null) {
            progressDispatcher = new SenderProgressDispatcher(
                    progressHandler);
        }
        loop.setConnectionDispatcher(connectionDispatcher);
        loop.setErrorDispatcher(errorDispatcher);
        loop.setProgressDispatcher(progressDispatcher);
    }

    /**
     * Register an async observer for background orphan-slot drainer events.
     * May be called either before or after {@link #startOrphanDrainers} —
     * when called before, the drainer pool picks it up as its submit-time
     * default; when called after, it propagates to the pool AND to every
     * live drainer (per-drainer re-assignment while running is explicitly
     * permitted by the drainer's listener contract). Pass {@code null} to
     * clear. {@code synchronized} to coordinate with
     * {@code startOrphanDrainers}: a concurrent submit either observes the
     * pool listener already set or is covered by the snapshot propagation.
     */
    public synchronized void setDrainerListener(BackgroundDrainerListener listener) {
        this.drainerListener = listener;
        BackgroundDrainerPool pool = drainerPool;
        if (pool != null) {
            // Submit-time fallback for drainers not yet submitted...
            pool.setListener(listener);
            // ...and direct re-assignment for the ones already running (the
            // pool listener is only applied at submit time, never after).
            ObjList<BackgroundDrainer> live =
                    pool.snapshot();
            for (int i = 0, n = live.size(); i < n; i++) {
                live.getQuick(i).setListener(listener);
            }
        }
    }

    /**
     * Installs the positive witness {@link #awaitDeferredEngineClose} runs
     * once it actually begins parking, so a test can prove the await engaged
     * instead of completing inline -- see
     * {@code SymbolDictRecycleDeferredCloseTest}.
     */
    @TestOnly
    public void setDeferredCloseParkWitnessForTesting(Runnable witness) {
        this.deferredCloseParkWitness = witness;
    }

    /**
     * Installs a witness {@link #getAckedFsn()} runs between its two volatile
     * reads (epoch base first, engine second), so a test can hold a monitor
     * thread on the torn (old base, fresh engine) pair across a real recycle.
     */
    @TestOnly
    public void setAckedFsnReadWitnessForTesting(Runnable witness) {
        this.ackedFsnReadWitness = witness;
    }

    /**
     * Installs the factory a symbol-dictionary recycle uses to rebuild its
     * cursor engine on the emptied slot ({@code Sender.build()} installs the
     * builder's). May be called before or after connect; takes effect at the
     * next arming check (a flush tail, or {@link #resetSymbolDictionary()}
     * with nothing in flight).
     * <p>
     * {@code null} stops arming from that next check on
     * ({@link #armIfEligible()} never arms a sender that cannot rebuild). It
     * does not reach a recycle that stays armed until then, nor one that is
     * pending, and either would find no factory at its rebuild, so it must
     * not be cleared while {@link #isResetArmed()} is true or a recycle is
     * pending.
     * <p>
     * The recycle keeps the slot owned through the slot's parent-anchored
     * logical lock (see {@link EngineRebuildFactory}), so the slot directory
     * needs a parent directory that can hold {@code .slot-locks}. On a bare
     * relative slot name, or under a parent where {@code .slot-locks} cannot
     * be created or opened, the first recycle attempt logs one WARN and the
     * sender stops arming: rows are still accepted and the dictionary keeps
     * growing, as on a sender with no factory. Any other failure to take the
     * lock, a transient one included, has the same effect; only a contention
     * is retried.
     *
     * @throws LineSenderException if the sender is closed
     */
    public void setEngineRebuildFactory(EngineRebuildFactory factory) {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        this.engineRebuildFactory = factory;
    }

    /**
     * Configure the user-supplied error handler. May be called either before
     * or after {@code connect()} — when called after, the change propagates
     * to the live dispatcher and takes effect on the next delivery. Pass
     * {@code null} to revert to the loud-not-silent default.
     */
    public void setErrorHandler(SenderErrorHandler handler) {
        SenderErrorHandler effective = handler != null ? handler : DefaultSenderErrorHandler.INSTANCE;
        this.errorHandler = effective;
        SenderErrorDispatcher d = errorDispatcher;
        if (d != null) {
            d.setHandler(effective);
        }
    }

    /**
     * Configure the bounded inbox capacity used by the dispatcher. Must be
     * called before {@code connect()}; later changes have no effect.
     * The minimum follows sf-client.md section 4.4: drop-oldest under bursts
     * needs a wide enough window to preserve the trailing category distribution.
     */
    public void setErrorInboxCapacity(int capacity) {
        if (capacity < MIN_ERROR_INBOX_CAPACITY) {
            throw new IllegalArgumentException("errorInboxCapacity must be >= "
                    + MIN_ERROR_INBOX_CAPACITY + ", was " + capacity);
        }
        this.errorInboxCapacity = capacity;
    }

    @TestOnly
    public void setLoopStartFaultForTesting(Runnable fault) {
        this.loopStartFault = fault;
    }

    @TestOnly
    public void setRecycleDeferredCloseMaxWaitMillisForTesting(long millis) {
        this.recycleDeferredCloseMaxWaitMillis = millis;
    }

    /**
     * Strict transactional mode: auto-flush ships rows as FLAG_DEFER_COMMIT frames
     * like {@link #setTransactional(boolean) transactional} mode, only an explicit
     * flush commits, and the open transaction never commits in parts. A row that
     * would push a table past the server's {@code qwp.max.uncommitted.rows}, or the
     * open transaction past what the client buffer can hold alongside the commit,
     * throws {@link TransactionTooLargeException} instead and is not added.
     * {@link #close()} discards an uncommitted transaction rather than committing
     * it. Its frames carry {@code FLAG_STRICT}, so a server never commits the
     * transaction in parts either: when the sender learned the server's limit only
     * after it accepted rows past it, the server refuses the transaction, and every
     * row and flush of it fails until it is rolled back. Enabling it enables
     * transactional mode; disabling it leaves transactional mode on.
     */
    public void setStrictTransactional(boolean strict) {
        setStrictTransactional(strict, strict);
    }

    private void setStrictTransactional(boolean strict, boolean requireStrictServer) {
        synchronized (strictModeLock) {
            if (strict && requireStrictServer && isServerStrictUnsupported) {
                int idx = currentEndpointIdx;
                Endpoint ep = idx >= 0 && idx < endpoints.size() ? endpoints.get(idx) : endpoints.get(0);
                throw new QwpStrictTransactionMismatchException(ep.host, ep.port);
            }
            this.strictTransactional = strict;
            this.requireStrictServer = strict && requireStrictServer;
            // The server refuses a strict frame that would reach its limit, rather than
            // commit the transaction in parts.
            encoder.setStrict(strict);
            if (strict) {
                this.transactional = true;
            }
        }
    }

    /**
     * Transactional mode: auto-flush ships rows as FLAG_DEFER_COMMIT frames and
     * only an explicit flush (or close) commits. A transaction that outgrows the
     * client buffer commits in parts: before a flush that does not fit beside the
     * frames already sent, the sender commits those frames and logs a warning.
     * Disabling it also disables {@link #setStrictTransactional(boolean) strict}
     * mode, which refuses rows instead.
     */
    public void setTransactional(boolean transactional) {
        if (!transactional) {
            synchronized (strictModeLock) {
                this.transactional = false;
                this.strictTransactional = false;
                this.requireStrictServer = false;
                encoder.setStrict(false);
            }
        } else {
            this.transactional = true;
        }
    }

    /**
     * Register an async observer for ack-watermark advances. May be called
     * either before or after {@code connect()} — post-connect changes
     * propagate to the live dispatcher and take effect on the next delivery.
     * Pass {@code null} to revert to the no-op default.
     *
     * <p>The handler is invoked on a dedicated daemon dispatcher thread, not
     * on the I/O thread or the producer thread — slow handlers cannot stall
     * publishing. Multiple deliveries are permitted across the lifetime of a
     * sender, with monotonically-increasing FSNs; see
     * {@link SenderProgressHandler}.
     */
    public void setProgressHandler(SenderProgressHandler handler) {
        SenderProgressHandler effective = handler != null ? handler : DefaultSenderProgressHandler.INSTANCE;
        this.progressHandler = effective;
        SenderProgressDispatcher d = progressDispatcher;
        if (d != null) {
            d.setHandler(effective);
        }
    }

    /**
     * Adds a SHORT column value to the current row.
     *
     * @param columnName the column name
     * @param value      the short value
     * @return this sender for method chaining
     */
    public QwpWebSocketSender shortColumn(CharSequence columnName, short value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.shortColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_SHORT, false);
            if (col != null) {
                col.addShort(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Starts orphan drainers for the given list of slot paths. Each path
     * gets its own drainer thread, capped at {@code maxBackgroundDrainers}
     * concurrent. Drainers run until the slot is fully drained or a
     * terminal error occurs (then they drop a {@code .failed} sentinel).
     * <p>
     * Should be called once, immediately after {@code connect()} returns.
     * Subsequent calls add more drainers to the same pool.
     */
    public synchronized void startOrphanDrainers(
            io.questdb.client.std.ObjList<String> orphanSlotPaths,
            int maxBackgroundDrainers,
            long segmentSizeBytes,
            long sfMaxTotalBytes
    ) {
        startOrphanDrainers(
                orphanSlotPaths,
                maxBackgroundDrainers,
                segmentSizeBytes,
                sfMaxTotalBytes,
                0L);
    }

    /**
     * Starts orphan drainers while preserving the foreground sender's periodic
     * store-and-forward checkpoint interval.
     */
    public synchronized void startOrphanDrainers(
            io.questdb.client.std.ObjList<String> orphanSlotPaths,
            int maxBackgroundDrainers,
            long segmentSizeBytes,
            long sfMaxTotalBytes,
            long syncIntervalNanos
    ) {
        if (orphanSlotPaths == null || orphanSlotPaths.size() == 0
                || maxBackgroundDrainers <= 0) {
            return;
        }
        if (drainerPool == null) {
            drainerPool = new io.questdb.client.cutlass.qwp.client.sf.cursor
                    .BackgroundDrainerPool(maxBackgroundDrainers);
            // Install the user listener as the pool's submit-time default so
            // the drainers submitted below observe it from their first event.
            drainerPool.setListener(this.drainerListener);
            // Route the drainers' reports through the sender's own error
            // dispatcher: async, bounded, and contained exactly like every
            // other SenderError. Two kinds arrive -- the data-loss report when a
            // drainer abandons a slot, and the non-terminal faults its drain loop
            // rides out (above all a credential the token provider cannot supply,
            // which nothing else would ever surface). The dispatcher field is read
            // lazily because it is created on connect, which can complete after
            // this pool is built; a null dispatcher (never connected) leaves the
            // site's own LOG line as the only announcement, same as before this sink.
            drainerPool.setErrorSink(err -> {
                SenderErrorDispatcher d = errorDispatcher;
                if (d != null) {
                    d.offer(err);
                }
            });
        }
        for (int i = 0, n = orphanSlotPaths.size(); i < n; i++) {
            String slot = orphanSlotPaths.get(i);
            // The drainer's connects must NOT be gated on the foreground
            // sender's lifecycle: close() stops the foreground I/O loop
            // BEFORE the drainer pool's graceful-drain window, so a
            // foreground-gated factory would reject every drainer
            // (re)connect with "sender closed during connect" during that
            // window, leaving the orphan slot un-drained (and Invariant B
            // forbids quarantining it on a transport-shaped error). Gate
            // each drainer's factory on the drainer's OWN stop flag
            // instead. The one-element array breaks the construction cycle
            // (the factory needs the drainer, the drainer's constructor
            // needs the factory); the ref write happens-before the drainer
            // runs because submit() publishes the task afterwards.
            final BackgroundDrainer[] ref =
                    new BackgroundDrainer[1];
            ReconnectSupplier factory = new ReconnectSupplier(
                    () -> {
                        BackgroundDrainer d = ref[0];
                        return d != null && d.isStopRequested();
                    },
                    "drainer stop requested during connect");
            BackgroundDrainer drainer =
                    new BackgroundDrainer(
                            slot, segmentSizeBytes, sfMaxTotalBytes,
                            syncIntervalNanos,
                            factory,
                            reconnectMaxDurationMillis,
                            reconnectInitialBackoffMillis,
                            reconnectMaxBackoffMillis,
                            durableAckTiers,
                            durableAckKeepaliveIntervalMillis,
                            maxFrameRejections,
                            poisonMinEscalationWindowMillis,
                            catchUpCapGapMinEscalationWindowMillis);
            ref[0] = drainer;
            drainerPool.submit(drainer);
        }
    }

    @Override
    public QwpWebSocketSender stringColumn(CharSequence columnName, CharSequence value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.stringColumn(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_VARCHAR, true);
            if (col != null) {
                col.addString(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender symbol(CharSequence columnName, CharSequence value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.symbol(columnName, value);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_SYMBOL, true);
            if (col != null) {
                col.addSymbol(value);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender table(CharSequence tableName) {
        checkNotClosed();
        checkRecycleFailure();
        if (pendingRollbackAction != null) {
            completePendingRollback();
        }
        if (recycleResume != RecycleResume.NONE) {
            resumeRecycleIfPending();
        } else if (resetArmed) {
            maybeRecycleForDictReset();
        }
        // Fast path: if table name matches current, skip hashmap lookup.
        if (currentTableName != null && currentTableBuffer != null && Chars.equals(tableName, currentTableName)) {
            if (activeSchemaBinding == UNRESOLVED_SCHEMA_BINDING
                    || (schemaMode != Sender.SchemaMode.OFF
                    && currentTableBuffer.getRowCount() == 0
                    && !currentTableBuffer.hasInProgressRow())) {
                resolveRowContract();
            }
            return this;
        }
        // Prevent switching tables while a row is in progress.
        if (currentTableBuffer != null && currentTableBuffer.hasInProgressRow()) {
            throw new LineSenderException("cannot switch tables while row is in progress"
                    + " [currentTable=").put(currentTableName).put(']');
        }
        validateTableName(tableName);
        // Table changed - invalidate cached column references.
        cachedTimestampColumn = null;
        cachedTimestampNanosColumn = null;
        currentTableBuffer = tableBuffers.get(tableName);
        if (currentTableBuffer != null) {
            currentTableName = currentTableBuffer.getTableName();
        } else {
            currentTableName = tableName.toString();
            currentTableBuffer = newTableBuffer(currentTableName);
        }
        // Re-snap so sendRow()'s delta math is anchored to this table's
        // current byte count. The prior current table's bytes already match
        // its last-snapped value (the in-progress-row guard above ensures
        // no column setters ran on it since the last consistency point).
        currentTableBufferSnapshotBytes = currentTableBuffer.getBufferedBytes();
        // Resolve schema at the explicit table boundary. Setters retain the
        // same lookup as a fallback because the selected table also starts
        // implicit rows after completion, cancellation, and batch flushes.
        if (schemaMode != Sender.SchemaMode.OFF) {
            // Clear the previous table's cached contract first so a lookup
            // failure leaves the new table unresolved rather than stale.
            activeSchemaBinding = UNRESOLVED_SCHEMA_BINDING;
            resolveRowContract();
        }
        return this;
    }

    @Override
    public QwpWebSocketSender timestampColumn(CharSequence columnName, long value, ChronoUnit unit) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.timestampColumn(columnName, value, unit);
                return this;
            }
            if (unit == ChronoUnit.NANOS) {
                QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_TIMESTAMP_NANOS, true);
                if (col != null) {
                    col.addLong(value);
                }
            } else {
                long micros = toMicros(value, unit);
                QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_TIMESTAMP, true);
                if (col != null) {
                    col.addLong(micros);
                }
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    @Override
    public QwpWebSocketSender timestampColumn(CharSequence columnName, Instant value) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.timestampColumn(columnName, value);
                return this;
            }
            long micros = value.getEpochSecond() * 1_000_000L + value.getNano() / 1000L;
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_TIMESTAMP, true);
            if (col != null) {
                col.addLong(micros);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * Adds a UUID column value to the current row.
     *
     * @param columnName the column name
     * @param lo         the low 64 bits of the UUID
     * @param hi         the high 64 bits of the UUID
     * @return this sender for method chaining
     */
    public QwpWebSocketSender uuidColumn(CharSequence columnName, long lo, long hi) {
        checkNotClosed();
        checkTableSelected();
        try {
            QwpSchemaBinding binding = bindingForEffectiveWrite();
            if (binding != null) {
                binding.uuidColumn(columnName, lo, hi);
                return this;
            }
            QwpTableBuffer.ColumnBuffer col = currentTableBuffer.getOrCreateColumn(columnName, QwpConstants.TYPE_UUID, true);
            if (col != null) {
                col.addUuid(hi, lo);
            }
        } catch (RuntimeException | Error e) {
            throw onRowFailure(e);
        }
        return this;
    }

    /**
     * True iff this sender has at least once installed a live (connected
     * + upgraded) WebSocket. Sticky — once true, stays true even after a
     * subsequent disconnect, including through a symbol-dict recycle's
     * loop-null window (mid-swap, or after a failed reconnect setup).
     * Lets a {@link SenderErrorHandler} disambiguate a "never reached the
     * server" terminal failure (likely a config typo or firewall block)
     * from a "lost connection after we were up" failure (likely
     * transient). Returns {@code false} only if no loop has ever
     * connected in this sender's lifetime.
     */
    public boolean wasEverConnected() {
        // Sticky by contract: fall back to the sender-lifetime flag while no
        // loop is installed (mid-recycle, or after a failed reconnect setup).
        CursorWebSocketSendLoop l = cursorSendLoop;
        return hasLoopEverConnected || (l != null && l.hasEverConnected());
    }

    private static Throwable captureCloseError(Throwable terminalError, Throwable t) {
        if (terminalError == null) {
            return t;
        }
        if (terminalError != t) {
            terminalError.addSuppressed(t);
        }
        return terminalError;
    }

    private static long maskGeoHashBits(long value, int precisionBits) {
        return precisionBits >= 64 ? value : value & ((1L << precisionBits) - 1L);
    }

    private static void rethrowTerminal(Throwable t) {
        if (t == null) {
            return;
        }
        if (t instanceof RuntimeException) {
            throw (RuntimeException) t;
        }
        if (t instanceof Error) {
            throw (Error) t;
        }
        // Wrap any checked Throwable so close() stays declared without a
        // throws clause. flush/drain only ever raises RuntimeException
        // subclasses today, but defending against future changes here is
        // cheaper than chasing a leaked checked throw later. Pass the
        // original as cause so the stack trace and chained causes survive.
        throw new LineSenderException("close failed: " + t.getMessage(), t);
    }

    private static List<Endpoint> singleEndpoint(String host, int port) {
        return Collections.singletonList(new Endpoint(host, port));
    }

    /**
     * Records the server's advertised X-QWP-Max-Batch-Size and re-sizes the
     * byte trigger from it. A 0 advertisement means the server did not send
     * the header (older build). Called on every successful connect because a
     * rolling upgrade can leave neighbouring endpoints with different caps.
     * <p>
     * Always updates {@link #serverMaxBatchSize}, so the single-row guard in
     * {@link #sendRow} fires against the freshly advertised value. See
     * {@link #recomputeFrameBudget()} for the byte trigger.
     */
    @TestOnly
    public void applyServerBatchSizeLimit(int advertisedMaxBatchSize) {
        serverMaxBatchSize = advertisedMaxBatchSize;
        recomputeFrameBudget();
    }

    /**
     * Records the transaction limits the server advertised on the last
     * foreground handshake: its per-table {@code qwp.max.uncommitted.rows}
     * ({@code 0} when not advertised) and whether it confirmed rollback support.
     */
    @TestOnly
    public void applyServerTransactionLimits(long maxUncommittedRows, boolean rollbackEnabled) {
        synchronized (strictModeLock) {
            serverMaxUncommittedRows = maxUncommittedRows;
            isServerStrictUnsupported = maxUncommittedRows <= 0;
            serverRollbackEnabled = rollbackEnabled;
            isServerRollbackDeclined = !rollbackEnabled;
        }
    }

    private void atMicros(long timestampMicros) {
        // Add designated timestamp column (empty name for designated timestamp)
        // Use cached reference to avoid hashmap lookup per row
        if (cachedTimestampColumn == null) {
            cachedTimestampColumn = currentTableBuffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP);
        }
        cachedTimestampColumn.addLong(timestampMicros);
        sendRow();
    }

    private void atNanos(long timestampNanos) {
        // Add designated timestamp column (empty name for designated timestamp)
        // Use cached reference to avoid hashmap lookup per row
        if (cachedTimestampNanosColumn == null) {
            cachedTimestampNanosColumn = currentTableBuffer.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP_NANOS);
        }
        cachedTimestampNanosColumn.addLong(timestampNanos);
        sendRow();
    }

    /**
     * Resolves the connect timeout for one {@code buildAndConnect} walk.
     * Foreground connects honour the configured value verbatim: 0 (the
     * default) keeps the historical untimed native connect, bounded only by
     * the OS (SYN retries, 60-130s on Linux). Background (drainer) connects
     * get a finite fallback instead: during an outage a drainer is routinely
     * parked inside a blocking native connect that neither unpark nor
     * interrupt cancels, so the drainer pool's shutdownNow path (~3s into
     * sender.close()) reliably lands on the failed-stop protocol -- the
     * WebSocket client and microbatch buffers are deliberately leaked and
     * the slot lock is held until the OS deadline resolves the connect. A
     * finite background deadline bounds that window to seconds without
     * changing foreground semantics. Exposed for unit tests.
     */
    @TestOnly
    public static int effectiveConnectTimeoutMs(boolean background, int configuredMs) {
        return background && configuredMs <= 0 ? DEFAULT_BACKGROUND_CONNECT_TIMEOUT_MS : configuredMs;
    }

    /**
     * Best-effort close for a client being abandoned because a JVM Error is
     * about to be rethrown: under OOM {@code close()} itself can throw, and a
     * secondary failure must not mask the original Error. {@code close()} is
     * CAS-gated, so re-closing an already-closed client is a no-op.
     */
    private static void closeQuietlyOnError(WebSocketClient client) {
        try {
            client.close();
        } catch (Throwable ignored) {
            // best-effort; the original Error is what must surface
        }
    }

    /**
     * Builds the per-attempt WebSocket client for {@link #buildAndConnect}.
     * Production path delegates to {@link WebSocketClientFactory}; tests may
     * install {@link #clientFactoryOverride} to substitute a stub.
     */
    private WebSocketClient newWebSocketClient() {
        java.util.function.Supplier<WebSocketClient> override = clientFactoryOverride;
        if (override != null) {
            return override.get();
        }
        return tlsConfig != null
                ? WebSocketClientFactory.newTlsInstance(tlsConfig)
                : WebSocketClientFactory.newPlainTextInstance();
    }

    /**
     * Multi-endpoint connect walk shared by the foreground sender and the
     * background orphan drainers. One invocation sweeps the endpoint list,
     * performing a TCP/TLS connect plus a WebSocket upgrade per endpoint;
     * worst-case sweep duration is
     * {@code endpoints x (connect timeout + upgrade timeout)}:
     * <ul>
     *   <li>foreground walk: {@code connect_timeout} verbatim -- the default
     *       {@code 0} keeps the untimed native connect, bounded only by the
     *       OS SYN-retry deadline (60-130s per endpoint on Linux) -- plus
     *       {@code auth_timeout_ms} (default 15s) for the upgrade;</li>
     *   <li>background walk: 15s connect fallback
     *       ({@link #DEFAULT_BACKGROUND_CONNECT_TIMEOUT_MS}) plus
     *       {@code auth_timeout_ms} -- see
     *       {@link #effectiveConnectTimeoutMs(boolean, int)}.</li>
     * </ul>
     * <p>
     * Concurrency policy -- no network I/O under a sender-wide lock for
     * background work. FOREGROUND walks (the producer's initial connect and
     * the I/O loop's reconnects) hold {@link #connectWalkLock} across the
     * sweep: they own the shared round state and the lifecycle commits, and
     * can only ever wait behind another foreground walk (which cannot
     * happen by construction -- the lock is insurance). BACKGROUND (drainer)
     * walks take NO lock: each sweeps a private
     * {@link QwpHostHealthTracker.RoundCursor} -- full sweep, claim-at-pick,
     * ordered by the live shared health state -- and records results with
     * the health-only overloads ({@code markRoundAttempted=false}), so
     * concurrent drainer sweeps proceed in parallel with each other and
     * with the foreground, share health observations, and can neither
     * consume nor poison the foreground's round. The foreground's
     * reconnect and {@code close()} paths are therefore never queued
     * behind a drainer's endpoint walk.
     */
    private WebSocketClient buildAndConnect(ReconnectSupplier ctx, CursorWebSocketSendLoop.ConnectCancellation cancellation) {
        if (ctx.isBackground()) {
            // Lock-free: the walk below touches only internally-synchronized
            // hostTracker health state and walk-local/cursor-local state on
            // the background path.
            return connectWalk(ctx, cancellation);
        }
        connectWalkLock.lock();
        try {
            WebSocketClient client = connectWalk(ctx, cancellation);
            healthTracker.upgraded();
            return client;
        } catch (RuntimeException e) {
            // One failed connect round. A walk that a close() aborted is not a failure of the connection.
            if (!ctx.isAborted()) {
                healthTracker.roundFailed(e);
            }
            throw e;
        } finally {
            connectWalkLock.unlock();
        }
    }

    // Drop the in-flight connect handle once the walk has disposed a client on
    // a connect/upgrade FAILURE, so inFlight never dangles at a disposed client
    // across the inter-attempt backoff. Without this a concurrent
    // close()->cancel() could closeTraffic() a client the walk no longer owns;
    // proven a no-op on both production transports today (closed-fd closeTraffic
    // no-ops), but a future custom transport that threw on a closed socket would
    // spuriously loud-fail close(). Null-guarded: the no-arg reconnect() path
    // and the Unsafe.allocateInstance bare-loop tests pass a null handle. Pairs
    // with the success-path clear() after upgrade().
    private static void clearInFlight(CursorWebSocketSendLoop.ConnectCancellation cancellation) {
        if (cancellation != null) {
            cancellation.clear();
        }
    }

    /**
     * Steps 1-2 of the one-retry-after-401 rule (design/qwp-token-provider-spec.md, section 8.2): tells a
     * provider-backed credential that {@code presentedHeader} was rejected - a caching provider refreshes early,
     * waiting briefly for the fetch - and pulls the credential again. Returns the new header, or null when no
     * credential could be obtained, in which case the round's outcome stays the rejection.
     * <p>
     * Both calls run caller-supplied provider code that may block, so on a cancellable walk this thread is
     * published as being inside a credential pull, exactly like the pull before the walk: {@code close()} then
     * breaks it with an interrupt.
     */
    private String refreshCredentialAfterRejection(
            String presentedHeader,
            QwpAuthFailedException rejection,
            ReconnectSupplier ctx,
            CursorWebSocketSendLoop.ConnectCancellation cancellation
    ) {
        final Supplier<String> supplier = authorizationHeaderSupplier;
        if (cancellation != null) {
            cancellation.publishCredentialPull(Thread.currentThread());
            if (cancellation.isCancelled()) {
                cancellation.clearCredentialPull();
                throw new LineSenderException(ctx.abortMessage());
            }
        }
        try {
            if (supplier instanceof TokenProviderAuthHeader) {
                ((TokenProviderAuthHeader) supplier).onRejected(presentedHeader, rejection.getStatusCode());
            }
            return supplier.get();
        } catch (RuntimeException e) {
            // No fresh credential to retry with. Keep the provider's failure as a diagnostic of the rejection
            // the round ends with.
            rejection.addSuppressed(e);
            return null;
        } finally {
            if (cancellation != null) {
                cancellation.clearCredentialPull();
            }
        }
    }

    private WebSocketClient connectWalk(ReconnectSupplier ctx, CursorWebSocketSendLoop.ConnectCancellation cancellation) {
        // Background (drainer) factories share this connect walk -- endpoint
        // list and hostTracker HEALTH state (never the shared round: a
        // background sweep walks its own RoundCursor and records with
        // markRoundAttempted=false, so it cannot consume the foreground's
        // round or skew roundSeq) -- but must stay INVISIBLE
        // in the foreground sender's observable state. SenderConnectionEvents
        // describe the FOREGROUND connection's lifecycle, and the cap-derived
        // sizing (serverMaxBatchSize / effectiveAutoFlushBytes) guards the
        // FOREGROUND wire: a drainer connect that committed either would
        // fabricate lifecycle transitions the foreground never had, steal the
        // once-per-lifetime CONNECTED classification, and re-size the
        // producer's batch guard for a connection the producer is not on
        // (oversize batch -> ws-close[1009] -> poison-frame escalation caused
        // by background activity).
        final boolean background = ctx.isBackground();
        // Private full-sweep cursor for background walks: claim-at-pick over
        // cursor-local attempted bits makes the pick -> record pair safe
        // without any walk-wide lock, and guarantees every sweep tries every
        // endpoint exactly once regardless of concurrent walkers.
        final QwpHostHealthTracker.RoundCursor cursor =
                background ? hostTracker.newRoundCursor() : null;
        int previousIdx = ctx.previousIdx;
        if (previousIdx >= 0) {
            // Mid-stream wire failure -- the I/O loop just observed the active
            // connection drop and called us via the reconnect factory. Only a
            // FOREGROUND drop surfaces DISCONNECTED: a drainer's wire drop is
            // not a foreground outage, and reporting it would claim an outage
            // against an endpoint the foreground may be healthily using. The
            // hostTracker health penalty is recorded either way -- the drop
            // was real, whichever loop observed it.
            if (!background) {
                Endpoint priorEp = endpoints.get(previousIdx);
                dispatchConnectionEvent(
                        SenderConnectionEvent.Kind.DISCONNECTED,
                        priorEp.host, priorEp.port,
                        null, SenderConnectionEvent.NO_PORT,
                        SenderConnectionEvent.NO_ATTEMPT_NUMBER,
                        roundSeq,
                        null);
            }
            hostTracker.recordMidStreamFailure(previousIdx);
            ctx.previousIdx = -1;
        }
        // Shared-round lifecycle is foreground-only: a background walk must
        // not advance the round (or roundSeq, which numbers foreground
        // events) under the foreground's feet.
        if (!background && hostTracker.isRoundExhausted()) {
            roundSeq++;
            hostTracker.beginRound(true);
        }
        Throwable lastError = null;
        // Latches the first typed upgrade failure that won't fix on retry
        // within this connect window: durable-ack mismatch (cluster-wide config),
        // version mismatch (rolling upgrade across all endpoints), or any other
        // non-421 WebSocketUpgradeException (4xx/5xx). The catch block walks
        // remaining endpoints in case the failure is per-endpoint, then surfaces
        // this latched typed exception when the round ends without a successful
        // connect -- except that a plain non-421 WebSocketUpgradeException is
        // demoted below role-reject evidence in the epilogue: when any endpoint
        // answered 421+role in the same sweep, the window is transient and the
        // retriable role-mismatch classification wins (the demoted error rides
        // along as a suppressed diagnostic). Auth failures are NOT latched here
        // -- they throw immediately because a rejected credential is uniformly
        // rejected across the cluster.
        HttpClientException terminalUpgradeError = null;
        // The first capability gap of the round: a writable endpoint that answered 101 without the durable ack, the
        // strict transactions or the owner the sender asked for. Usually terminalUpgradeError latches it, but a plain
        // non-421 upgrade error met earlier takes the latch first, and the epilogue demotes that error when the round
        // also met a 421. The gap must still stand then, see the epilogue.
        HttpClientException capabilityGapError = null;
        QwpIngressRoleRejectedException lastRoleReject = null;
        Endpoint lastEndpoint = null;
        // Honor a close/stop that raced this (re)connect before doing any work - a token pull can make a
        // blocking network call - mirroring the per-endpoint check at the top of the walk below. Use the
        // context's abort gate, not the foreground loop's state: a background drainer must still be able to
        // (re)connect during the sender's close sequence, when the foreground loop is already stopped.
        if (ctx.isAborted()) {
            throw new LineSenderException(ctx.abortMessage());
        }
        // Resolve the Authorization header ONCE per (re)connect round, before the endpoint walk. For an
        // httpTokenProvider this queries the provider a single time - a fresh token per handshake round, as the
        // javadoc documents - NOT once per endpoint: a token-provider failure is cluster-wide (a failed silent
        // refresh, or not signed in), not a per-endpoint transport fault, so re-querying it per endpoint would
        // hammer the token endpoint with the same dead credential and mislabel the failure as "all endpoints
        // unreachable". A throw here is wrapped as QwpCredentialUnavailableException (below): the OFF initial
        // connect unwraps it and fails fast with the provider's own exception, and so does the SYNC one unless
        // the provider classified the failure retryable, in which case SYNC retries it within its budget. The
        // running background drainer treats it as a transient outage and retries it indefinitely with capped
        // backoff (never bounded by the reconnect budget, never terminal), so even a persistent credential
        // outage keeps the buffered rows in store-and-forward rather than terminating the sender (Invariant B).
        // Mirrors QwpQueryClient, which likewise resolves the credential once before its endpoint walk.
        // Publish this thread as being inside the pull BEFORE making it, then re-check cancellation, exactly
        // as the per-endpoint connect below does with the WebSocketClient. The pull is the one blocking call
        // in the walk that cancel()'s closeTraffic() cannot reach - it runs caller-supplied HttpTokenProvider
        // code - and it can outlast close()'s shutdown budget, so cancel() breaks it with an interrupt
        // instead. Skipped on the foreground path, where cancellation is null and close() is not racing us.
        if (cancellation != null) {
            cancellation.publishCredentialPull(Thread.currentThread());
            if (cancellation.isCancelled()) {
                cancellation.clearCredentialPull();
                throw new LineSenderException(ctx.abortMessage());
            }
        }
        String authHeader;
        try {
            authHeader = authorizationHeaderSupplier == null ? null : authorizationHeaderSupplier.get();
        } catch (RuntimeException e) {
            // Tag the failure CLASS so each context applies the right policy: a credential we cannot acquire is
            // not a transport outage. A foreground connect that fails startup on it unwraps this and rethrows the
            // provider's own exception, so build() surfaces the provider's error directly rather than an internal
            // wrapper; a SYNC connect retries a retryable one within its budget first. The running background
            // drainer, by contrast, treats it as a transient outage and retries it indefinitely under Invariant B
            // -- never bounding it by the reconnect budget, never latching a terminal -- so a recoverable
            // credential outage never drops a producer store-and-forward promised to keep alive.
            throw new QwpCredentialUnavailableException(e);
        } finally {
            // Drop the marker as soon as the pull returns, so a later cancel() cannot interrupt this thread
            // at an arbitrary point in the walk. Mirrors ConnectCancellation.clear() for the in-flight client.
            if (cancellation != null) {
                cancellation.clearCredentialPull();
            }
        }
        // One retry after a 401 per round (design/qwp-token-provider-spec.md, section 8.2): when an upgrade that
        // presented a DYNAMIC credential is rejected with a refreshable 401, the provider is told, the credential
        // is pulled again and, if it changed, the SAME endpoint is retried at once. The retried attempt is not an
        // endpoint failure: it records no health penalty, fires no event, and does not consume the round's pick.
        // A static credential never gets it - re-presenting the same bytes cannot change the answer.
        boolean isAuthRetryAvailable = hasDynamicCredential();
        int retryIdx = -1;
        while (true) {
            if (ctx.isAborted()) {
                throw new LineSenderException(ctx.abortMessage());
            }
            int idx;
            if (retryIdx >= 0) {
                idx = retryIdx;
                retryIdx = -1;
            } else {
                idx = background ? cursor.next() : hostTracker.pickNext();
            }
            if (idx < 0) break;
            Endpoint ep = endpoints.get(idx);
            lastEndpoint = ep;
            // Attempt numbers exist for foreground observability only. A
            // background walk fires no events and must not skew the numbering
            // the user sees on subsequent foreground events.
            long attemptNumber = background
                    ? SenderConnectionEvent.NO_ATTEMPT_NUMBER
                    : ++roundConnectAttemptSeq;
            WebSocketClient newClient = newWebSocketClient();
            try {
                newClient.setQwpMaxVersion(QwpConstants.VERSION);
                newClient.setQwpClientId(QwpConstants.CLIENT_ID);
                newClient.setQwpDurableAckTiers(durableAckTiers);
                if (!background && schemaMode != Sender.SchemaMode.OFF) {
                    newClient.requestQwpSchema();
                }
                newClient.setQwpOwnedBy(ownedBy);
                // Ask every server whether it accepts the rollback control frame;
                // only one that confirms ever receives it.
                newClient.setQwpRequestRollback(true);
                newClient.setConnectTimeout(effectiveConnectTimeoutMs(background, connectTimeoutMs));
                if (cancellation != null) {
                    // Publish the client we are about to block on so a
                    // concurrent CursorWebSocketSendLoop.close() can break its
                    // traffic and unwind a black-holed native connect
                    // (connect_timeout=0 => OS SYN-retry) instead of hanging on
                    // the untimed shutdown-latch await. The publish-then-check
                    // handshake pairs with ConnectCancellation.cancel(): if we
                    // observe cancellation here we skip the blocking connect
                    // entirely; otherwise cancel() observed this client and
                    // breaks it. The walk's per-attempt catch disposes the
                    // client and, since running has flipped false, the
                    // top-of-loop ctx.isAborted() gate ends the walk.
                    cancellation.publish(newClient);
                    if (cancellation.isCancelled()) {
                        throw new LineSenderException(ctx.abortMessage());
                    }
                }
                newClient.connect(ep.host, ep.port);
                int upgradeTimeoutMs = (int) Math.min(authTimeoutMs, Integer.MAX_VALUE);
                // Present the header resolved once above for this handshake. On a failover to a later endpoint
                // the same round's token is reused (a token is cluster-wide), so the provider is queried once
                // per reconnect round, not once per endpoint.
                newClient.upgrade(WRITE_PATH, upgradeTimeoutMs, authHeader);
                if (cancellation != null) {
                    // connect()+upgrade() completed: this client is no longer
                    // blocking, so drop it from the in-flight handle before it
                    // becomes the loop's `client` field. close() must then break
                    // its traffic via the field path exactly once -- leaving it
                    // in the handle too would double-shut-down the socket.
                    cancellation.clear();
                }
            } catch (HttpClientException e) {
                // Close BEFORE classify: the sibling catch (Error) below does not
                // guard catch-arm bodies, so an Error thrown inside classify()
                // (it allocates on the role-reject/auth paths) would escape with
                // the client's fd and native buffers open. Safe to reorder --
                // classify reads only heap fields (upgradeRejectRole/Zone,
                // upgradeStatusCode) that are set during upgrade() and survive
                // close().
                newClient.close();
                clearInFlight(cancellation);
                HttpClientException classified = QwpUpgradeFailures.classify(newClient, ep.host, ep.port, e);
                if (classified instanceof QwpIngressRoleRejectedException) {
                    QwpIngressRoleRejectedException re = (QwpIngressRoleRejectedException) classified;
                    hostTracker.recordRoleReject(idx, re.isTransient(), !background);
                    lastError = re;
                    lastRoleReject = re;
                    if (!background) {
                        dispatchConnectionEvent(
                                SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                                ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                                attemptNumber, roundSeq, re);
                    }
                    continue;
                }
                if (classified instanceof QwpAuthFailedException) {
                    QwpAuthFailedException rejection = (QwpAuthFailedException) classified;
                    if (isAuthRetryAvailable && rejection.isTokenRefreshable()) {
                        isAuthRetryAvailable = false;
                        String refreshed = refreshCredentialAfterRejection(
                                authHeader, rejection, ctx, cancellation);
                        if (refreshed != null && !refreshed.equals(authHeader)) {
                            LOG.info("{}:{} rejected the token with {}; retrying the same endpoint once with a "
                                    + "refreshed token", ep.host, ep.port, rejection.getStatusCode());
                            authHeader = refreshed;
                            retryIdx = idx;
                            continue;
                        }
                    }
                    // Auth is uniform across the cluster; we won't keep walking
                    // endpoints. Fire AUTH_FAILED before throwing so the user
                    // listener observes the classification of the round's final
                    // outcome at the moment the walk gives up, ahead of the producer
                    // thread learning via LineSenderException on the next
                    // API call. A 401 that earned the same-endpoint retry above
                    // fires nothing: only the round's final outcome is reported.
                    if (!background) {
                        dispatchConnectionEvent(
                                SenderConnectionEvent.Kind.AUTH_FAILED,
                                ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                                attemptNumber, roundSeq, classified);
                    }
                    throw classified;
                }
                if (terminalUpgradeError == null && (
                        classified instanceof QwpVersionMismatchException
                                || (classified instanceof WebSocketUpgradeException
                                && !((WebSocketUpgradeException) classified).isRoleMismatch()))) {
                    terminalUpgradeError = classified;
                }
                if (capabilityGapError == null && classified instanceof QwpOwnedByMismatchException) {
                    capabilityGapError = classified;
                }
                hostTracker.recordTransportError(idx, !background);
                lastError = classified;
                if (!background) {
                    dispatchConnectionEvent(
                            SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                            ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                            attemptNumber, roundSeq, classified);
                }
                continue;
            } catch (Exception e) {
                newClient.close();
                clearInFlight(cancellation);
                hostTracker.recordTransportError(idx, !background);
                lastError = e;
                if (!background) {
                    dispatchConnectionEvent(
                            SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                            ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                            attemptNumber, roundSeq, e);
                }
                continue;
            } catch (Error e) {
                // JVM failure (OOM, LinkageError, StackOverflowError) during
                // connect/upgrade. Without this catch the half-built client
                // escaped with its fd and native buffers open -- unreachable
                // by GC, freed only in close(). Close it quietly: under OOM
                // close() itself can throw, and a secondary failure must not
                // mask the original Error. Deliberately NO hostTracker penalty
                // and NO ENDPOINT_ATTEMPT_FAILED event -- a JVM failure is not
                // endpoint health data, and misclassifying it would poison the
                // walk. Rethrow: every retry loop upstream (connectWithRetry,
                // the cursor reconnect loop, BackgroundDrainer) rethrows Error
                // rather than retrying, so this stays a loud one-shot failure.
                closeQuietlyOnError(newClient);
                clearInFlight(cancellation);
                throw e;
            }
            // Guard the post-upgrade tail: from here until newClient is
            // returned, an escaping JVM Error would leak the CONNECTED
            // client's fd and native buffers -- the same class the
            // connect/upgrade catch (Error) arm above closes over. The
            // success-event dispatch is the realistic trigger: it allocates
            // the SenderConnectionEvent plus a deque node, and on a clean
            // first connect it is also the dispatcher's first offer(), which
            // lazy-starts the dispatcher thread (Thread.start() can itself
            // fail with OOM). Same contract as the arm above: close quietly
            // (a secondary failure must not mask the original Error) and
            // rethrow. close() is CAS-gated, so re-closing after the
            // durable-ack arm's own close is a no-op.
            try {
                if (durableAckTiers != DurableAckTiers.NONE && !newClient.isServerDurableAckEnabled()) {
                    newClient.close();
                    hostTracker.recordRoleReject(idx, false, !background);
                    QwpDurableAckMismatchException ackErr = new QwpDurableAckMismatchException(
                            ep.host, ep.port, durableAckTiers, newClient.getServerDurableAckEcho());
                    if (terminalUpgradeError == null) {
                        terminalUpgradeError = ackErr;
                    }
                    if (capabilityGapError == null) {
                        capabilityGapError = ackErr;
                    }
                    lastError = ackErr;
                    if (!background) {
                        dispatchConnectionEvent(
                                SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                                ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                                attemptNumber, roundSeq, ackErr);
                    }
                    continue;
                }
                if (!background && schemaMode == Sender.SchemaMode.STRICT && !newClient.isQwpSchemaEnabled()) {
                    newClient.close();
                    hostTracker.recordRoleReject(idx, false, true);
                    QwpSchemaMismatchException schemaErr = new QwpSchemaMismatchException(ep.host, ep.port);
                    if (terminalUpgradeError == null) {
                        terminalUpgradeError = schemaErr;
                    }
                    if (capabilityGapError == null) {
                        capabilityGapError = schemaErr;
                    }
                    lastError = schemaErr;
                    dispatchConnectionEvent(
                            SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                            ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                            attemptNumber, roundSeq, schemaErr);
                    continue;
                }
                // After every capability check that can skip the endpoint: a foreground
                // connection that passes the strict check commits to this endpoint below.
                final boolean strictRejected;
                boolean shouldWarnOldServer = false;
                int previousLiveIdx = -1;
                if (background) {
                    strictRejected = requireStrictServer && newClient.getServerMaxUncommittedRows() <= 0;
                } else {
                    final long advertisedMaxUncommittedRows = newClient.getServerMaxUncommittedRows();
                    final boolean rollbackEnabled = newClient.isServerRollbackEnabled();
                    synchronized (strictModeLock) {
                        if (requireStrictServer && advertisedMaxUncommittedRows <= 0) {
                            strictRejected = true;
                        } else {
                            strictRejected = false;
                            previousLiveIdx = currentEndpointIdx;
                            currentEndpointIdx = idx;
                            applyServerTransactionLimits(advertisedMaxUncommittedRows, rollbackEnabled);
                            if (strictTransactional && !requireStrictServer
                                    && advertisedMaxUncommittedRows <= 0
                                    && !isOldServerStrictWarned) {
                                isOldServerStrictWarned = true;
                                shouldWarnOldServer = true;
                            }
                        }
                    }
                }
                if (strictRejected) {
                    newClient.close();
                    hostTracker.recordRoleReject(idx, false, !background);
                    QwpStrictTransactionMismatchException strictErr =
                            new QwpStrictTransactionMismatchException(ep.host, ep.port);
                    if (terminalUpgradeError == null) {
                        terminalUpgradeError = strictErr;
                    }
                    if (capabilityGapError == null) {
                        capabilityGapError = strictErr;
                    }
                    lastError = strictErr;
                    if (!background) {
                        dispatchConnectionEvent(
                                SenderConnectionEvent.Kind.ENDPOINT_ATTEMPT_FAILED,
                                ep.host, ep.port, null, SenderConnectionEvent.NO_PORT,
                                attemptNumber, roundSeq, strictErr);
                    }
                    continue;
                }
                hostTracker.recordSuccess(idx, !background);
                ctx.previousIdx = idx;
                if (background) {
                    // Walk bookkeeping only: recordSuccess feeds the shared health
                    // tracker and ctx.previousIdx arms this factory's own
                    // mid-stream-failure handling on its next reconnect. No
                    // lifecycle event, no CONNECTED/RECONNECTED/FAILED_OVER
                    // classification state, no producer batch re-sizing -- the
                    // drainer's lifecycle is observable via
                    // BackgroundDrainerListener and the drainer counters, never
                    // the foreground connection-event stream.
                    return newClient;
                }
                // Classify the success. CONNECTED only fires once per sender
                // lifetime; subsequent successes are RECONNECTED (same endpoint
                // as before) or FAILED_OVER (different endpoint). hasEverConnected
                // is set after the classification so the very first success picks
                // CONNECTED before flipping the flag.
                SenderConnectionEvent.Kind successKind;
                String prevHost = null;
                int prevPort = SenderConnectionEvent.NO_PORT;
                if (!hasEverConnected) {
                    successKind = SenderConnectionEvent.Kind.CONNECTED;
                    hasEverConnected = true;
                } else if (previousLiveIdx == idx) {
                    successKind = SenderConnectionEvent.Kind.RECONNECTED;
                } else {
                    successKind = SenderConnectionEvent.Kind.FAILED_OVER;
                    if (previousLiveIdx >= 0) {
                        Endpoint prevEp = endpoints.get(previousLiveIdx);
                        prevHost = prevEp.host;
                        prevPort = prevEp.port;
                    }
                }
                dispatchConnectionEvent(
                        successKind, ep.host, ep.port, prevHost, prevPort,
                        attemptNumber, roundSeq, null);
                // Refresh the cap-derived state before returning the new client so
                // the producer thread observes the new endpoint's advertised
                // X-QWP-Max-Batch-Size from the next sendRow onwards. Skipping this
                // on a mid-stream failover leaves the sender sized for the prior
                // endpoint's cap; an oversize row then escapes the producer-side
                // guard and trips a wire-level ws-close[1009] downstream.
                applyServerBatchSizeLimit(newClient.getServerMaxBatchSize());
                if (shouldWarnOldServer) {
                    LOG.warn("server does not advertise X-QWP-Max-Uncommitted-Rows [host={}, port={}]; "
                                    + "continuing with client-side strict limits (assuming {} uncommitted rows per table), "
                                    + "but older servers ignore FLAG_STRICT and commit a table in parts if their "
                                    + "qwp.max.uncommitted.rows is lower. Upgrade the server, set transaction=strict "
                                    + "to fail fast against older servers, or set transaction=on for non-strict mode",
                            ep.host, ep.port, QwpConstants.DEFAULT_SERVER_MAX_UNCOMMITTED_ROWS);
                }
                return newClient;
            } catch (Error e) {
                closeQuietlyOnError(newClient);
                throw e;
            }
        }
        // Round walked every endpoint without a success. Surface
        // ALL_ENDPOINTS_UNREACHABLE before any of the typed throws so a
        // single failed sweep produces exactly one such event regardless of
        // which terminal branch fires next. The connectLoop wrapper retries,
        // and each retry that re-enters this method and fails again produces
        // its own ALL_ENDPOINTS_UNREACHABLE event.
        if (!background && lastEndpoint != null) {
            dispatchConnectionEvent(
                    SenderConnectionEvent.Kind.ALL_ENDPOINTS_UNREACHABLE,
                    lastEndpoint.host, lastEndpoint.port,
                    null, SenderConnectionEvent.NO_PORT,
                    SenderConnectionEvent.NO_ATTEMPT_NUMBER, roundSeq, lastError);
        }
        // Role-reject evidence outranks a latched plain non-421 upgrade
        // error. In a mixed sweep -- e.g. [replica(421+role),
        // replica(421+role), node(503)] -- the co-occurring 421+role
        // responses are positive evidence of a transient failover/promotion
        // window; throwing the latched 5xx/4xx here would misclassify that
        // window as terminal (dead foreground sender, or a drainer slot
        // quarantine via BackgroundDrainer markFailed). Only plain
        // WebSocketUpgradeException is demoted: the typed capability gaps
        // (QwpVersionMismatchException, and QwpCapabilityMismatchException's
        // durable-ack and strict-transaction subclasses) extend
        // HttpClientException directly, so they fall through this
        // check and stay terminal even when replicas role-rejected in the
        // same sweep -- the contract the durable-ack paragraph below
        // documents and relies on. QwpOwnedByMismatchException stays terminal
        // too: a writable endpoint answered 101 without confirming the owner,
        // so the round did find a primary, one that cannot set the owner, and
        // demoting the failure would report a missing primary instead.
        if (terminalUpgradeError != null
                && !(lastRoleReject != null
                && terminalUpgradeError instanceof WebSocketUpgradeException
                && !(terminalUpgradeError instanceof QwpOwnedByMismatchException))) {
            throw terminalUpgradeError;
        }
        if (capabilityGapError != null) {
            // A plain non-421 upgrade error met before the capability gap took
            // the latch, and the round's 421 demoted it above. The demotion
            // holds for that error, which may be part of a failover window,
            // but not for the gap: the round did find a writable endpoint, one
            // that lacks the capability, so it reports that rather than a
            // missing primary, as it does when it meets the gap first. The
            // demoted error rides along as a suppressed diagnostic.
            assert lastRoleReject != null && terminalUpgradeError != null;
            capabilityGapError.addSuppressed(terminalUpgradeError);
            throw capabilityGapError;
        }
        if (lastRoleReject != null) {
            // Every endpoint either role-rejected the /write/v4 upgrade or
            // failed with a demoted non-421 upgrade error: right now the
            // reachable, role-classified nodes are all replicas (or
            // primary-catchup). That is a TRANSIENT failover window, not a
            // terminal condition -- a replica can be promoted and a primary
            // will reappear. Surface it as a retriable
            // QwpRoleMismatchException so the SYNC/ASYNC connect and
            // reconnect loops keep the rows in store-and-forward and retry
            // within reconnect_max_duration_millis (for an SF sender the only
            // terminal condition is SF exhaustion).
            //
            // This holds even when durable ack was requested: a replica that
            // gets promoted serves durable ack, so an all-replica window must
            // NOT be reported as a durable-ack mismatch. Doing so conflated a
            // transient role state with a permanent capability gap and hard-
            // failed HA senders that should have recovered on promotion. A
            // genuine capability gap -- an endpoint that upgrades but does not
            // advertise durable ack -- is still terminal: it is raised as
            // terminalUpgradeError above, before this block.
            QwpRoleMismatchException ex = new QwpRoleMismatchException(
                    QwpIngressRoleRejectedException.ROLE_PRIMARY,
                    null,
                    "walked all " + endpoints.size()
                            + " endpoint(s); no endpoint matches target="
                            + QwpIngressRoleRejectedException.ROLE_PRIMARY
                            + "; last observed role=" + lastRoleReject.getRole()
                            + " at " + lastRoleReject.getHost() + ':' + lastRoleReject.getPort());
            ex.initCause(lastRoleReject);
            if (terminalUpgradeError != null) {
                // Keep the demoted non-421 upgrade error observable for
                // diagnostics without changing the surfaced classification.
                ex.addSuppressed(terminalUpgradeError);
            }
            throw ex;
        }
        LineSenderException ex = new LineSenderException(lastError);
        ex.put("Failed to connect: ");
        if (lastEndpoint == null) {
            ex.put("no endpoints available");
        } else {
            ex.put("all ").put(endpoints.size()).put(" endpoint(s) unreachable; last=")
                    .put(lastEndpoint.host).put(':').put(lastEndpoint.port);
        }
        throw ex;
    }

    private Throwable captureCloseErrorIfUnowned(
            Throwable terminalError,
            Throwable t,
            Throwable alreadyOwnedByUser
    ) {
        if (t == alreadyOwnedByUser) {
            return terminalError;
        }
        if (cursorSendLoop != null
                && t == cursorSendLoop.getTerminalError()
                && errorDispatcher != null
                && errorDispatcher.hasDeliveredTerminalToCustomHandler()) {
            return terminalError;
        }
        return captureCloseError(terminalError, t);
    }

    private void checkConnectionError() {
        LineSenderException error = connectionError.get();
        if (error != null) {
            // Refresh the stack so subsequent public API calls point at the
            // call that observed the terminal sender state, not the I/O thread
            // that originally recorded the failure.
            error.fillInStackTrace();
            throw error;
        }
        // Poll the cursor I/O loop's terminalError too. Without this, a fatal
        // wire / server-rejection error recorded by the I/O thread would
        // only surface on the next flush() / close() — every row-level
        // method (table, longColumn, atNow, etc.) routes through
        // checkNotClosed → checkConnectionError, so failing to poll here
        // means callers can keep accumulating rows long after the sender
        // is already broken.
        // Snapshot once: the recycle nulls cursorSendLoop on the producer
        // thread while a monitor thread may be inside awaitAckedFsn.
        CursorWebSocketSendLoop loop = cursorSendLoop;
        if (loop != null) {
            loop.checkError();
        }
    }

    private void checkNotClosed() {
        if (closed) {
            throw new LineSenderException("Sender is closed");
        }
        checkConnectionError();
    }

    /**
     * Terminal latch for the one symbol-dictionary recycle failure that is not
     * resumable: a rebuilt engine that recovered UNACKED frames from the slot
     * the outgoing engine's fully-drained close was supposed to have emptied
     * (see {@link #completeRecycleRebuild}). That proves the everything-acked
     * barrier the swap rests on was breached, so the producer's fresh
     * dictionary and the slot's on-disk state have diverged and this sender
     * refuses further use. Every OTHER recycle failure -- a wedged SF worker,
     * an interrupted producer thread, a momentary rebuild fault, a
     * post-cleanup fsync warning, a failed step-7 reconnect -- is transient:
     * it throws to the triggering caller, leaves the counter un-bumped and
     * the recycle pending ({@link #recycleResume}), and the next send
     * finishes the swap. Checked by {@link #table(CharSequence)}, the
     * flush-family entry points ({@link #flush()}, {@link #flushAndGetSequence()},
     * {@link #drain(long)}, {@link #awaitAckedFsn(long, long)}), the
     * rollback/reset entry points ({@link #reset()}, {@link #rollback()},
     * {@link #discardTransactionForReuse()}), and {@code sendRow()} (closing
     * the fluent-chain corner where a caller continues {@code .symbol(...).atNow()}
     * against a {@code currentTableBuffer} selected before the latch, without
     * an intervening {@code table()} call) -- deliberately NOT by
     * {@link #close()}, which must still be able to tear down a latched sender.
     */
    private void checkRecycleFailure() {
        if (recycleFailure != null) {
            throw new LineSenderException(recycleFailure)
                    .put("sender is terminal: symbol dictionary recycle failed");
        }
    }

    private void checkTableSelected() {
        if (currentTableBuffer == null) {
            throw new LineSenderException("table() must be called before adding columns");
        }
    }

    private void clearPendingTables() {
        for (int i = 0, n = pendingTables.size(); i < n; i++) {
            pendingTables.getQuick(i).setListedPending(false);
        }
        pendingTables.setPos(0);
    }

    private synchronized Throwable closeRemainingResources(Throwable terminalError) {
        if (closeCleanupStarted) {
            return terminalError;
        }
        closeCleanupStarted = true;
        try {
            try {
                buffer0.close();
            } catch (Throwable t) {
                LOG.error("Error closing buffer0: {}", String.valueOf(t));
                terminalError = captureCloseError(terminalError, t);
            }
            try {
                buffer1.close();
            } catch (Throwable t) {
                LOG.error("Error closing buffer1: {}", String.valueOf(t));
                terminalError = captureCloseError(terminalError, t);
            }
            if (client != null) {
                try {
                    client.close();
                } catch (Throwable t) {
                    LOG.error("Error closing WebSocket client: {}", String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
                client = null;
            }
            // Release the recycle's logical lock FIRST: after an abandoned swap this
            // sender may still hold it, and the owned engine's reclaiming close below
            // unlinks the logical lock pair only when nothing holds it. The engine's
            // directory flock keeps the slot exclusive until that close completes.
            releaseRecycleSlotLock();
            if (ownsCursorEngine && cursorEngine != null) {
                CursorSendEngine engine = cursorEngine;
                try {
                    // reclaimLogicalSlotLockOnClose is false when a caller above us
                    // (Sender.build()) still HOLDS the parent-anchored logical lock:
                    // unlinking it here would free the pathname without releasing the
                    // flock, letting the next acquireLogical create a second inode.
                    engine.close(reclaimLogicalSlotLockOnClose);
                } catch (Throwable t) {
                    LOG.error("Error closing owned CursorSendEngine: {}", String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
                if (engine.isCloseCompleted()) {
                    cursorEngine = null;
                    ownsCursorEngine = false;
                    slotLockReleased = true;
                } else {
                    slotLockReleased = false;
                    retainedEngine = engine;
                }
            } else if (retainedEngine == null) {
                // No engine and nothing retained: no flock left to report.
                slotLockReleased = true;
            } else {
                // A recycle retained this engine: its deferred-close await
                // timed out, so it still holds the slot flock and the flag
                // stays false for isSlotLockReleased() to re-probe. The recycle
                // also detached its release listener, so that a late release
                // could not mark a rebuilt engine's flock as released. A closed
                // sender never rebuilds, which leaves this engine the only
                // possible holder: re-attach the listener so the owning pool
                // learns of the release the moment it lands, not at its next
                // re-probe. The engine runs it at once if the release already
                // happened. Guarded: a failing pool callback must not skip the
                // dispatcher closes below.
                try {
                    retainedEngine.setSlotLockReleaseListener(this::onSlotLockReleased);
                } catch (Throwable t) {
                    LOG.error("Error attaching the slot-lock listener to the retained engine: {}",
                            String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
            }
            if (errorDispatcher != null) {
                try {
                    errorDispatcher.close();
                } catch (Throwable t) {
                    LOG.error("Error closing error dispatcher: {}", String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
            }
            if (progressDispatcher != null) {
                try {
                    progressDispatcher.close();
                } catch (Throwable t) {
                    LOG.error("Error closing progress dispatcher: {}", String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
            }
            if (connectionDispatcher != null) {
                try {
                    connectionDispatcher.close();
                } catch (Throwable t) {
                    LOG.error("Error closing connection dispatcher: {}", String.valueOf(t));
                    terminalError = captureCloseError(terminalError, t);
                }
            }
            LOG.info("QwpWebSocketSender closed");
            return terminalError;
        } finally {
            closeCleanupComplete = true;
        }
    }

    /**
     * Collects the batch's non-empty tables into {@link #flushTableNames} /
     * {@link #flushTableBuffers} and returns how many there are. One walk of
     * {@link #pendingTables}, in first-row order, for the whole flush; a listed
     * table whose rows were since discarded is skipped.
     */
    private int collectNonEmptyTables() {
        flushTableNames.setPos(0);
        flushTableBuffers.setPos(0);
        for (int i = 0, n = pendingTables.size(); i < n; i++) {
            QwpTableBuffer tableBuffer = pendingTables.getQuick(i);
            if (tableBuffer.getRowCount() > 0) {
                flushTableNames.add(tableBuffer.getTableName());
                flushTableBuffers.add(tableBuffer);
            }
        }
        return flushTableBuffers.size();
    }

    /**
     * Closes the deferred group left behind by {@link #publishDictionaryChunks} when
     * the flush that was meant to close it throws instead.
     * <p>
     * Every dictionary chunk carries {@code FLAG_DEFER_COMMIT}, so the server withholds
     * its ack and CLAMPS the connection's cumulative-ack watermark until the group
     * commits. Published frames cannot be rolled back, and the batch is deliberately
     * retained on the failure paths that reach here -- so without this, {@code ackedFsn}
     * freezes for the connection's whole life: trim stops for every frame, the ring
     * fills, and each retry appends another full copy of the dictionary (full-dict mode
     * re-derives {@code deltaBaseline == -1}, so chunking restarts from id 0). The
     * process stops ingesting until it is restarted, even though the on-disk state
     * self-heals -- recovery retires a deferred-only tail as an aborted transaction.
     * <p>
     * Committing is the same recovery {@code close()} already performs for an orphaned
     * group, just early enough to keep the producer alive. It is safe for the chunks
     * themselves: they carry no rows, and re-registering the same ids with the same
     * strings is not a redefinition. When the failure came from the SPLIT path the
     * group may also contain some of the batch's table frames, so the commit can apply
     * a partial batch -- accepted deliberately, because the split took those tables
     * out of the retained batch, so its retry sends only the others and every row
     * still lands once, whereas leaving the group open kills ingestion outright.
     * <p>
     * Never in transactional mode: there the group belongs to the caller's open
     * transaction, whose flush() commits it and whose rollback() or reset() discards
     * it, so committing it here would commit the transaction behind the caller's back.
     * <p>
     * Best-effort: the commit publishes through the same seal path that just failed, so
     * it can fail too. Its failure is attached to the original as a suppressed cause
     * rather than replacing it.
     */
    private void commitOrphanedDictionaryChunks(Throwable primary) {
        try {
            sendCommitMessage();
        } catch (Throwable t) {
            if (t != primary) {
                primary.addSuppressed(t);
            }
        }
    }

    private Endpoint currentEndpoint() {
        int idx = currentEndpointIdx;
        return idx < 0 ? null : endpoints.get(idx);
    }

    /**
     * Build and offer a connection event to the dispatcher. No-op when the
     * dispatcher has not been allocated yet (e.g. very early in connect()
     * before ensureConnected wired it up). The dispatcher itself is
     * non-blocking and drops on overflow; this helper is safe to call from
     * any thread.
     */
    private void dispatchConnectionEvent(
            SenderConnectionEvent.Kind kind,
            String host,
            int port,
            String previousHost,
            int previousPort,
            long attemptNumber,
            long roundNumber,
            Throwable cause
    ) {
        SenderConnectionDispatcher d = connectionDispatcher;
        if (d == null) {
            return;
        }
        d.offer(new SenderConnectionEvent(
                kind, host, port, previousHost, previousPort,
                attemptNumber, roundNumber, cause, System.currentTimeMillis()));
    }

    /**
     * Bounded drain on close: block until {@code ackedFsn >= publishedFsn}
     * or until {@code closeFlushTimeoutMillis} elapses. {@code <= 0} skips
     * the drain (fast close). On timeout, throw a {@link LineSenderException}
     * so the caller cannot silently lose data — close() collects the
     * exception, finishes shutdown, and rethrows it from close() itself.
     * SF-mode users can recover the unacked tail by reopening a sender on
     * the same SF directory; memory-mode users have no recovery path and
     * must treat this as fatal.
     * <p>
     * A latched terminal error means the server will never ACK up to
     * {@code target}, so the drain must stop on it regardless. Whether it is
     * also re-thrown from close() is a separate surfacing policy that mirrors
     * the step-2 safety net in {@link #close()}:
     * <ul>
     *   <li>{@code errorOwnedByCustomHandler == true}: a custom error handler
     *   has already delivered this terminal to the user, so stop silently —
     *   re-throwing here would double-signal it (the M3 drainOnClose
     *   double-signal).</li>
     *   <li>{@code errorOwnedByCustomHandler == false}: re-throw via
     *   {@code checkError()} to preserve the loud safety net (a
     *   config-string-only caller's only channel). The throw also breaks the
     *   loop; an error a synchronous {@code flush()}/{@code at()} caller
     *   already owns is then suppressed by close()'s
     *   {@code terminalError == alreadyOwnedByUser} check, so it is not
     *   double-signalled either.</li>
     * </ul>
     *
     * @param errorOwnedByCustomHandler whether the async dispatcher has already delivered a terminal to a
     *                                  user-installed handler
     * @param restoreInterrupt          close()-scoped carrier that restores any consumed interrupt only after
     *                                  the remaining teardown waits have completed
     */
    private void drainOnClose(boolean errorOwnedByCustomHandler, boolean[] restoreInterrupt) {
        if (closeFlushTimeoutMillis <= 0L) {
            return;
        }
        long published = cursorEngine.publishedFsn();
        // Never wait for uncommitted deferred frames: the server withholds
        // their acks by design (FLAG_DEFER_COMMIT rows are rolled back on
        // error/demote/disconnect and must stay replayable client-side), so a
        // drain targeting them can only time out. The drain target is the last
        // commit-bearing frame this session published, or -- for a ring
        // recovered from disk with no commit published this session -- the
        // recovered commit boundary.
        long boundary = Math.max(lastCommitBoundaryFsn, cursorEngine.recoveredCommitBoundaryFsn());
        long target = Math.min(published, boundary);
        if (target < published) {
            long externalTarget = fsnEpochBase + target;
            long externalPublished = fsnEpochBase + published;
            LOG.warn("close() abandoning {} uncommitted deferred frame(s) [commitBoundaryFsn={}, publishedFsn={}] "
                            + "-- their transaction was never committed; the server rolls their rows back. "
                            + "Call flush() before close() to commit, or ignore if the abort is intentional.",
                    published - target, externalTarget, externalPublished);
        }
        if (cursorEngine.ackedFsn() >= target) {
            return;
        }
        Runnable hook = closeDrainWaitingHook;
        closeDrainWaitingHook = null;
        if (hook != null) {
            try {
                hook.run();
            } catch (Throwable t) {
                // A test witness must never prevent production resource cleanup.
                LOG.error("Error in close-drain-waiting test hook: {}", String.valueOf(t));
            }
        }
        final long startNanos = System.nanoTime();
        final long budgetNanos = TimeUnit.MILLISECONDS.toNanos(closeFlushTimeoutMillis);
        restoreInterrupt[0] |= Thread.interrupted();
        try {
            Thread me = Thread.currentThread();
            ackWaiters.add(me); // once per drain, see AckWaiters
            try {
                while (true) {
                    if (cursorEngine.ackedFsn() >= target) {
                        break;
                    }
                    // PoolHousekeeper.stop() escalates to interrupt when this close runs past its join budget. A carried
                    // interrupt makes parkNanos return immediately without clearing the flag, turning the remainder of a
                    // close drain (up to 60s by default) into a full-core spin. Consume any later interrupt before the
                    // next paced wait, remember it, and restore the flag once the whole close exits.
                    if (Thread.interrupted()) {
                        restoreInterrupt[0] = true;
                    }
                    // Stop on a latched terminal (acks will never reach target);
                    // surface it only when no other channel already delivered it.
                    if (errorOwnedByCustomHandler) {
                        if (cursorSendLoop.getTerminalError() != null) {
                            return;
                        }
                    } else {
                        cursorSendLoop.checkError();
                    }
                    long remainingNanos = budgetNanos - (System.nanoTime() - startNanos);
                    if (remainingNanos <= 0L) {
                        long acked = cursorEngine.ackedFsn();
                        long externalTarget = fsnEpochBase + target;
                        long externalAcked = fsnEpochBase + acked;
                        // Name the outage the I/O thread is riding out, when there is one. A
                        // foreground sender now retries endpoint-policy rejections indefinitely,
                        // so a revoked token reaches the operator HERE, and blaming timeout
                        // tuning for what is actually an auth failure would misdirect them.
                        CursorWebSocketSendLoop loop = cursorSendLoop;
                        Throwable outage = loop == null ? null : loop.lastReconnectError();
                        LOG.warn("close() drain timed out after {}ms [target={} acked={}], pending data may be lost{}",
                                closeFlushTimeoutMillis, externalTarget, externalAcked,
                                outage == null ? "" : "; wire is not draining: " + outage.getMessage());
                        throw new LineSenderException("close() drain timed out after ")
                                .put(closeFlushTimeoutMillis).put(" ms [targetFsn=")
                                .put(externalTarget).put(", ackedFsn=").put(externalAcked)
                                .put("] - server did not acknowledge ")
                                .put(target - acked)
                                .put(outage == null
                                        ? " pending batches; data may be lost (use larger closeFlushTimeoutMillis or smaller batches)"
                                        : " pending batches; the wire is not draining: " + outage.getMessage());
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(this, remainingNanos);
                }
            } finally {
                ackWaiters.remove(me);
            }
        } finally {
            // Close the last-iteration race: an interrupt can land after the loop observes its final ACK but
            // before it exits. Keep teardown interrupt-neutral and hand the signal back only at close()'s outer
            // boundary, after cursorSendLoop.close() and drainerPool.close() have spent their join budgets.
            restoreInterrupt[0] |= Thread.interrupted();
        }
    }

    /**
     * Ensures the active buffer is ready for writing (in FILLING state).
     * If the buffer is in RECYCLED state, resets it. If it's in use, waits for it.
     */
    private void ensureActiveBufferReady() {
        if (activeBuffer.isFilling()) {
            return; // Already ready
        }

        if (activeBuffer.isRecycled()) {
            // Buffer was recycled but not reset - reset it now
            activeBuffer.reset();
            return;
        }

        // Buffer is in use (SEALED or SENDING) - wait for it
        // Use a while loop to handle spurious wakeups and race conditions with the latch
        while (activeBuffer.isInUse()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Waiting for active buffer [id={}, state={}]", activeBuffer.getBatchId(), MicrobatchBuffer.stateName(activeBuffer.getState()));
            }
            boolean recycled = activeBuffer.awaitRecycled(30, TimeUnit.SECONDS);
            if (!recycled) {
                throw new LineSenderException("Timeout waiting for active buffer to be recycled");
            }
        }

        // Buffer should now be RECYCLED - reset it
        if (activeBuffer.isRecycled()) {
            activeBuffer.reset();
        }
    }

    private void ensureConnected() {
        checkNotClosed();
        resumeRecycleIfPending();
        if (connected) {
            return;
        }
        if (cursorEngine == null) {
            throw new LineSenderException("cursor engine must be attached before connect");
        }
        // Allocate the connection-event dispatcher BEFORE any buildAndConnect
        // attempt so fire points inside buildAndConnect (CONNECTED,
        // ENDPOINT_ATTEMPT_FAILED, AUTH_FAILED, ALL_ENDPOINTS_UNREACHABLE,
        // FAILED_OVER, RECONNECTED) always have a real sink. Dispatcher
        // dispatcher thread is lazy-started on the first offer().
        if (connectionDispatcher == null) {
            connectionDispatcher = new SenderConnectionDispatcher(
                    connectionListener, connectionListenerInboxCapacity);
        }
        CursorWebSocketSendLoop.ReconnectFactory reconnectFactory = newReconnectFactory();
        // initialConnectMode is an *initialization* policy. After the first
        // successful connect the SF contract forbids foreground connects on
        // the producer thread, so re-entries (the recycle's step 7, or its
        // retry after a failed loop start) always defer to the I/O thread.
        Sender.InitialConnectMode effectiveMode = hasInitialConnectRun
                ? Sender.InitialConnectMode.ASYNC
                : initialConnectMode;
        switch (effectiveMode) {
            case SYNC:
                client = CursorWebSocketSendLoop.connectWithRetry(
                        reconnectFactory,
                        reconnectMaxDurationMillis,
                        reconnectInitialBackoffMillis,
                        reconnectMaxBackoffMillis,
                        "initial connect");
                break;
            case ASYNC:
                // Defer the actual connect to the I/O thread. The user thread
                // returns immediately; rows accumulate in the cursor SF engine.
                // Encoder stays at its default (V1 -- the only supported wire
                // version today). Frames written before the first successful
                // connect commit to V1 because cursor segments are immutable;
                // a future version bump must account for that. Transport
                // failures retry indefinitely on the I/O thread (Invariant B).
                // But a terminal auth, upgrade or capability rejection on the
                // INITIAL deferred connect -- before the wire is ever up -- is
                // surfaced to the async SenderErrorHandler and latched for a
                // close() rethrow, not retried. A re-entry after a prior
                // connect (the recycle's step 7) seeds the fresh loop with
                // markEverConnected(), so the same rejection there is retried
                // like any post-connect failure.
                client = null;
                break;
            case OFF:
            default:
                try {
                    client = reconnectFactory.reconnect();
                } catch (QwpCredentialUnavailableException e) {
                    // The caller configured the token provider, so surface the provider's own exception (and
                    // its message) rather than the internal marker: a credential failure on a foreground
                    // connect is the caller's to see, not a transport-shaped wrapper.
                    throw e.providerFailure();
                } catch (RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new LineSenderException(e).put("Failed to connect");
                }
                break;
        }

        try {
            cursorSendLoop = new CursorWebSocketSendLoop(
                    client, cursorEngine,
                    0L,
                    reconnectFactory,
                    reconnectInitialBackoffMillis,
                    reconnectMaxBackoffMillis,
                    durableAckTiers,
                    durableAckKeepaliveIntervalMillis,
                    maxFrameRejections,
                    poisonMinEscalationWindowMillis,
                    catchUpCapGapMinEscalationWindowMillis,
                    CursorWebSocketSendLoop.ReconnectPolicy.FOREGROUND,
                    fsnEpochBase);
            // Seed recovered tail symbols before wiring healthTracker / dispatchers so
            // a transient pre-start mirror allocation failure cannot latch the shared
            // healthTracker in FAILED across an ensureConnected() retry.
            if (recoveredTailMirrorMaxSymbolId >= 0 && deltaDictEnabled) {
                cursorSendLoop.seedMirrorUpTo(globalSymbolDictionary, recoveredTailMirrorMaxSymbolId);
            }
            cursorSendLoop.setAckProgressListener(ackWaiters::signal);
            // Sender-lifetime counters: adopted before start(), like the
            // dispatchers, so the fresh loop keeps counting where the recycle's
            // outgoing loop stopped.
            cursorSendLoop.adoptCounters(counters);
            // Plug the async-delivery sink before start() so the I/O thread
            // never observes a null dispatcher between recordFatal and
            // notification — the test for null in dispatchError handles
            // even unconfigured paths, but starting wired is cleaner.
            if (errorDispatcher == null) {
                errorDispatcher = new SenderErrorDispatcher(errorHandler, errorInboxCapacity);
            }
            cursorSendLoop.setErrorDispatcher(errorDispatcher);
            cursorSendLoop.setKeepaliveIntervalMillis(keepaliveIntervalMillis);
            // Symmetric progress dispatcher: lazy-allocated mirror of the
            // error path. Wired before start() for the same reason -- the
            // I/O thread should never observe a null dispatcher between
            // an ack arrival and the notify call.
            if (progressDispatcher == null) {
                progressDispatcher = new SenderProgressDispatcher(progressHandler);
            }
            cursorSendLoop.setProgressDispatcher(progressDispatcher);
            // Connection-event dispatcher: lets the cursor I/O loop fire
            // DISCONNECTED on outage entry. Sender-side fire points
            // (buildAndConnect) write directly to connectionDispatcher; this
            // getter just shares the same instance with the loop. (Invariant B:
            // the loop no longer fires a terminal budget-exhaustion event -- it
            // retries indefinitely.)
            cursorSendLoop.setConnectionDispatcher(connectionDispatcher);
            // AUTO falls back to the legacy contract when the wire drops under a
            // lookup, so the lookup must fail right away rather than ride the
            // reconnect. STRICT keeps it pending for the replacement connection.
            cursorSendLoop.setAbandonSchemaLookupOnDisconnect(schemaMode == Sender.SchemaMode.AUTO);
            cursorSendLoop.setConnectionHealthTracker(healthTracker);
            // Seed the fresh loop's own hasEverConnected before it can observe
            // any endpoint-policy failure: without this, a symbol-dict
            // recycle's rebuilt loop starts believing it has never connected
            // (ASYNC startup always hands the constructor a null client),
            // which would wrongly re-arm endpointPolicyFailureIsTerminal()'s
            // startup-terminal branch for a FOREGROUND sender that already
            // reached the server in a prior loop instance.
            if (hasLoopEverConnected) {
                cursorSendLoop.markEverConnected();
            }
            cursorSendLoop.seedSchemaCache(recycledSchemaCache);
            if (loopStartFault != null) {
                loopStartFault.run();
            }
            cursorSendLoop.start();
            // The started loop owns its copy; a failed start keeps these for the retry.
            recycledSchemaCache.clear();
            recoveredTailMirrorMaxSymbolId = -1;
        } catch (Throwable t) {
            // start() (or dispatcher construction) failed after cursorSendLoop was
            // assigned. Close it so a caller that retries -- re-entering
            // ensureConnected and reassigning cursorSendLoop above -- cannot orphan
            // a recovered slot's ctor-seeded native mirror (freed only by close()
            // or the I/O loop, neither of which has run). close() is idempotent and
            // frees the mirror via its loopNeverRan path; it also closes the shared
            // client, so the client.close() below is a safe idempotent no-op.
            if (cursorSendLoop != null) {
                cursorSendLoop.close();
                cursorSendLoop = null;
            }
            if (client != null) {
                client.close();
                client = null;
            }
            Endpoint ep = currentEndpoint();
            LineSenderException ex = new LineSenderException(t);
            ex.put("Failed to start cursor I/O thread for ");
            if (ep == null) {
                ex.put("<unbound>");
            } else {
                ex.put(ep.host).put(':').put(ep.port);
            }
            throw ex;
        }

        if (client != null) {
            Endpoint ep = currentEndpoint();
            String host = ep == null ? "<unbound>" : ep.host;
            int port = ep == null ? -1 : ep.port;
            encoder.setVersion((byte) client.getServerQwpVersion());
            // serverMaxBatchSize / effectiveAutoFlushBytes were already
            // refreshed by buildAndConnect just before it returned this
            // client; same path runs on every reconnect.
            LOG.info("Connected to WebSocket [host={}, port={}, qwpVersion={}, serverMaxBatchSize={}, effectiveAutoFlushBytes={}]",
                    host, port, client.getServerQwpVersion(), serverMaxBatchSize, effectiveAutoFlushBytes);
            hasLoopEverConnected = true;
        } else {
            // Deferred connect: the I/O thread will drive it, on the sender's
            // true initial connect (hasInitialConnectRun still false here) or
            // on a post-initial re-entry such as the recycle's step 7. Either
            // way the encoder keeps whatever version was already negotiated
            // (V1 -- the only supported wire version today); a re-entry never
            // resets it. The per-batch symbol-dict watermark still gets reset
            // for consistency with the sync path; the post-connect replay
            // path needs no producer-side reset signal (see below).
            Endpoint ep = endpoints.get(0);
            if (hasInitialConnectRun) {
                LOG.info("Reconnect deferred to I/O thread [firstHost={}, firstPort={}, endpointCount={}]",
                        ep.host, ep.port, endpoints.size());
            } else {
                LOG.info("Initial connect deferred to I/O thread [firstHost={}, firstPort={}, endpointCount={}]",
                        ep.host, ep.port, endpoints.size());
            }
        }
        // Server starts fresh on each connection, so reset the per-batch
        // symbol-dict watermark when nothing is staged against it. Every frame
        // still carries its full inline schema, and the fresh server's dictionary
        // is re-established either by a full-dict frame (full-dict mode) or by an
        // I/O-thread catch-up frame before replay (delta mode), so post-reconnect
        // replay needs no producer-side reset signal.
        resetSymbolDictStateForNewConnection();
        connectionError.set(null);

        connected = true;
        hasInitialConnectRun = true;
    }

    /**
     * Selects the wire contract at an explicit table boundary or before the first
     * effective value of an implicit row.
     * <p>
     * A table pins one schema snapshot per batch. Once the table holds pending rows,
     * later rows of the same batch validate against that snapshot without consulting
     * the cache; the first row after a flush or reset adopts whatever the cache holds
     * by then, which ACK schema feedback keeps current. While the wire is up, a cached
     * snapshot the server has not confirmed for {@code schema_ttl_millis}
     * (default {@link #DEFAULT_SCHEMA_TTL_MILLIS}) is looked
     * up again first; see {@link #resolveConfirmedSchema}. A known-column rejection
     * verifies the schema immediately (capped at 1/s) and schedules a deferred flush
     * and rebind via {@code SCHEMA_CHANGED}; see {@link #onRowFailure} and
     * {@link #recheckRejectingSchema}.
     * <p>
     * When no snapshot is pinned, the configured {@link Sender.SchemaMode} decides
     * between a schema lookup and the legacy contract; see
     * {@link #resolveSchemaForCurrentTable()}.
     */
    private QwpSchemaBinding bindingForEffectiveWrite() {
        Object binding = activeSchemaBinding;
        if (binding == null) {
            return null;
        }
        return binding == UNRESOLVED_SCHEMA_BINDING ? resolveRowContract() : (QwpSchemaBinding) binding;
    }

    private void invalidateRowContract() {
        activeSchemaBinding = schemaMode == Sender.SchemaMode.OFF ? null : UNRESOLVED_SCHEMA_BINDING;
    }

    private QwpSchemaBinding resolveRowContract() {
        QwpSchemaBinding binding = resolveBindingForEffectiveWrite();
        if (binding != null && currentTableBuffer.getSchemaFreshness().isRecheckDue()) {
            activeSchemaBinding = UNRESOLVED_SCHEMA_BINDING;
        } else {
            activeSchemaBinding = binding;
        }
        return binding;
    }

    private QwpSchemaBinding resolveBindingForEffectiveWrite() {
        QwpSchemaBinding pinned = currentTableBuffer.getSchemaBinding();
        if (currentTableBuffer.hasInProgressRow()) {
            return pinned;
        }
        ensureConnected();
        if (strictTransactional) {
            // An already-refused or buffer-full strict transaction cannot accept another
            // row or publish buffered rows on a schema refresh. Fail here rather than
            // returning a stale pinned binding that would throw SCHEMA_CHANGED on a retry.
            checkTransactionNotRefused();
            if (txnBufferFull) {
                throw transactionTooLargeForClientBuffer("so the row was not added");
            }
        }
        QwpSchemaFreshness freshness = currentTableBuffer.getSchemaFreshness();
        if (pinned != null && (freshness.hasPendingSchemaRefresh() || recheckRejectingSchema(pinned))) {
            if (currentTableBuffer.getRowCount() > 0) {
                if (strictTransactional) {
                    // Before flushing old-schema rows onto the ring, ensure a lower server
                    // row limit learned since they were buffered does not already forbid
                    // committing the transaction.
                    checkTransactionFitsServerLimit();
                }
                // Flush the pending rows encoded under the previous schema so the
                // buffer is empty and can bind to the refreshed schema below. Pass
                // isAutoFlush=false: unlike sendRow()'s post-row auto-flush, this flush
                // runs before the new row starts and must empty currentTableBuffer (or
                // throw TransactionTooLargeException when strict mode has no room),
                // rather than silently returning with stale pinned rows intact.
                flushPendingRows(transactional || deferCommit, false);
            }
            freshness.clearPendingSchemaRefresh();
        }
        // A table buffer keeps one contract while it holds rows; the first row
        // after the flush consults the schema again.
        if (currentTableBuffer.getRowCount() > 0) {
            return pinned;
        }
        QwpSchemaResponse latest = resolveSchemaForCurrentTable();
        if (latest == null) {
            return selectLegacyContract();
        }
        currentTableBuffer.getSchemaFreshness().clearLegacyFallback();
        if (pinned != null && isSnapshotOf(pinned, latest)) {
            return pinned;
        }
        return installSchemaBinding(latest);
    }

    private static boolean isSnapshotOf(QwpSchemaBinding binding, QwpSchemaResponse schema) {
        return binding.getTableId() == schema.getTableId()
                && binding.getMetadataVersion() == schema.getMetadataVersion();
    }

    /**
     * Looks the current table up again after a prior rejection could not verify
     * against the server immediately, and reports whether the server's schema
     * differs from the snapshot.
     * <p>
     * After a column type change, a sender whose rows all fail against the old
     * type never reaches the {@code at()} that could flush its batch, so no reply
     * reports the change, and the batch keeps the snapshot while it holds rows.
     * The re-check needs a connected wire, waits up to {@code schemaWaitMillis}
     * (abandoning immediately on disconnect), and runs at most once per
     * second per table, so values that are invalid under
     * the current schema cost little. A failed lookup, including one on a wire
     * without schema support, says nothing about the schema, so it keeps the
     * snapshot. It defers the table's next lookup from the end of its wait by at
     * least the time it waited, as a failed lookup in {@link #resolveConfirmedSchema}
     * does, so a server that never answers does not stall every second.
     */
    private boolean recheckRejectingSchema(QwpSchemaBinding pinned) {
        QwpSchemaFreshness freshness = currentTableBuffer.getSchemaFreshness();
        if (!freshness.isRecheckDue()) {
            return false;
        }
        // The caller ran ensureConnected(), which installs a loop; the lookup after
        // this re-check dereferences it the same way.
        assert cursorSendLoop != null;
        // A lookup on a wire that is down, replaying a backlog, or backed up
        // behind unsent/unacked frames would stall the producer. Keep the
        // rejection due until the wire catches up.
        if (!cursorSendLoop.isWireUp() || isWireBacklogged() || !cursorSendLoop.isSchemaEnabled()) {
            return false;
        }
        final long nowNanos = nanoClock.getAsLong();
        final long connectionEpoch = cursorSendLoop.getConnectionEpoch();
        if (!freshness.takeRecheck(nowNanos, SCHEMA_RECHECK_MIN_INTERVAL_NANOS, connectionEpoch)) {
            return false;
        }
        final QwpSchemaResponse latest;
        try {
            latest = cursorSendLoop.revalidateSchema(currentTableBuffer.getSchemaKey(), schemaWaitMillis, true);
        } catch (LineSenderSchemaException e) {
            freshness.onRowRejected();
            if (e.getReason() == LineSenderSchemaException.Reason.ACCESS_DENIED) {
                throw e;
            }
            deferFailedCheck(freshness, nowNanos, connectionEpoch);
            return false;
        }
        freshness.confirmRecheck(nanoClock.getAsLong());
        if (!isSnapshotOf(pinned, latest)) {
            freshness.markPendingSchemaRefresh();
            return true;
        }
        return false;
    }

    /**
     * Resolves the current table's schema under the configured
     * {@link Sender.SchemaMode}, or returns {@code null} when the row must take the
     * legacy contract: the mode is OFF, or, in AUTO, the server negotiated legacy
     * QWP or the schema is not obtainable.
     * <p>
     * STRICT enforces {@code X-QWP-Schema: enabled} at WebSocket upgrade, waits
     * for the first upgrade and then for the lookup within one
     * {@code schemaWaitMillis} budget, and lets lookup failures propagate. AUTO
     * never waits on a dead wire: before the first upgrade it takes the legacy
     * contract outright, while the wire is down, replaying a backlog, or backed
     * up behind unsent or unacknowledged frames it consults only the cache, and a
     * lookup that ends in {@code SCHEMA_UNAVAILABLE} (a drop under it, a timeout,
     * a server-side unavailability) or {@code UNSUPPORTED_FEATURE} (an oversized
     * or unsupported schema response) selects the legacy contract instead of failing
     * the row. A failed cold lookup in AUTO defers retries on the same connection
     * epoch by one second so a silent peer does not stall both
     * {@code table()} and the first setter. Access denial still fails the row.
     */
    private QwpSchemaResponse resolveSchemaForCurrentTable() {
        QwpSchemaResponse schema = lookUpSchemaForCurrentTable();
        if (schema == null || schema.getResult() != QwpSchemaProtocol.RESULT_TOO_LARGE) {
            return schema;
        }
        // The coordinator caches TOO_LARGE, so this costs no round trip per batch.
        if (schemaMode == Sender.SchemaMode.STRICT) {
            throw new LineSenderSchemaException(LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE,
                    currentTableName, null,
                    "schema lookup failed [reason=UNSUPPORTED_FEATURE, table=" + currentTableName
                            + ", detail=schema could not be returned within the discovery response limit]");
        }
        logAutoLegacyFallback("too_large");
        return null;
    }

    private QwpSchemaResponse lookUpSchemaForCurrentTable() {
        if (schemaMode == Sender.SchemaMode.OFF) {
            return null;
        }
        final long budgetNanos = TimeUnit.MILLISECONDS.toNanos(schemaWaitMillis);
        final String key = currentTableBuffer.getSchemaKey();
        if (schemaMode == Sender.SchemaMode.STRICT) {
            final long startNanos = System.nanoTime();
            cursorSendLoop.awaitInitialConnection(remainingSchemaMillis(startNanos, budgetNanos));
            // STRICT writes no rows to a table it cannot describe, so no ACK feedback
            // ever reports that the table shrank: ask again instead of trusting a
            // cached TOO_LARGE. AUTO keeps the cache hit; its legacy rows earn feedback.
            QwpSchemaResponse cached = cursorSendLoop.peekSchema(key);
            if (cached != null && cached.getResult() == QwpSchemaProtocol.RESULT_TOO_LARGE) {
                return cursorSendLoop.refreshSchema(key, remainingSchemaMillis(startNanos, budgetNanos));
            }
            return resolveConfirmedSchema(key, cached, startNanos, budgetNanos, cursorSendLoop.getConnectionEpoch());
        }
        if (!cursorSendLoop.hasEverConnected()) {
            logAutoLegacyFallback("before_initial_connect");
            return null;
        }
        if (!cursorSendLoop.isWireUp()) {
            return peekCachedOrAutoFallback(key, "wire_down");
        }
        if (!cursorSendLoop.isSchemaEnabled()) {
            logAutoLegacyFallback("legacy_server");
            return null;
        }
        if (cursorSendLoop.isCatchingUp()) {
            return peekCachedOrAutoFallback(key, "replay_catch_up");
        }
        final QwpSchemaResponse cached = cursorSendLoop.peekSchema(key);
        if (cached == null && isLiveWireBacklogged()) {
            return peekCachedOrAutoFallback(key, "send_backlog");
        }
        final long startNanos = System.nanoTime();
        final long connectionEpoch = cursorSendLoop.getConnectionEpoch();
        final QwpSchemaFreshness freshness = currentTableBuffer.getSchemaFreshness();
        final long checkStartNanos = nanoClock.getAsLong();
        if (cached == null
                && freshness.isCheckDeferred(checkStartNanos, SCHEMA_RECHECK_MIN_INTERVAL_NANOS, connectionEpoch)) {
            logAutoLegacyFallback("schema_unavailable");
            return null;
        }
        try {
            return resolveConfirmedSchema(key, cached, startNanos, budgetNanos, connectionEpoch);
        } catch (LineSenderSchemaException e) {
            if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                deferFailedCheck(freshness, checkStartNanos, connectionEpoch);
                logAutoLegacyFallback("schema_unavailable");
                return null;
            }
            if (e.getReason() == LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE) {
                logAutoLegacyFallback("unsupported_feature");
                return null;
            }
            throw e;
        }
    }

    private QwpSchemaResponse peekCachedOrAutoFallback(String key, String fallbackReason) {
        cursorSendLoop.checkError();
        // Frames of this batch reach the server after the reconnect or replay, and
        // their replies confirm the cache as of their flush.
        currentTableBuffer.getSchemaFreshness().markConsulted();
        QwpSchemaResponse cached = cursorSendLoop.peekSchema(key);
        if (cached == null) {
            logAutoLegacyFallback(fallbackReason);
        }
        return cached;
    }

    private void logAutoLegacyFallback(String reason) {
        if (currentTableBuffer.getSchemaFreshness().recordLegacyFallback(reason)) {
            LOG.warn("QWP schema_mode=auto fell back to legacy encoding [table={}, reason={}]",
                    currentTableName, reason);
        }
    }

    /**
     * Returns {@code cached} if the server confirmed it within
     * {@code schema_ttl_millis} (default {@link #DEFAULT_SCHEMA_TTL_MILLIS}) or
     * the wire is down, replaying a backlog,
     * or backed up behind unsent or unacknowledged frames. Otherwise looks the
     * table up and confirms the result as of the lookup's completion so a wait
     * past the age limit does not leave the schema immediately stale again.
     * <p>
     * A lookup that fails with {@code SCHEMA_UNAVAILABLE} says nothing about the
     * schema: the batch keeps the cached entry, and the next re-check waits out the
     * age limit on the same connection epoch, so {@code table()} and the first setter
     * do not both wait on a silent server. Other failures, and any failure without a
     * cached entry, propagate as for a cold lookup.
     */
    private QwpSchemaResponse resolveConfirmedSchema(
            String key,
            QwpSchemaResponse cached,
            long startNanos,
            long budgetNanos,
            long connectionEpoch
    ) {
        QwpSchemaFreshness freshness = currentTableBuffer.getSchemaFreshness();
        freshness.markConsulted();
        final long nowNanos = nanoClock.getAsLong();
        if (cached != null
                && (!freshness.isExpired(
                        nowNanos,
                        schemaTtlNanos,
                        Math.min(schemaTtlNanos, SCHEMA_RECHECK_MIN_INTERVAL_NANOS),
                        schemaOkFsn(),
                        connectionEpoch)
                || !cursorSendLoop.isWireUp()
                || isWireBacklogged())) {
            return cached;
        }
        try {
            QwpSchemaResponse fresh = cursorSendLoop.revalidateSchema(key, remainingSchemaMillis(startNanos, budgetNanos));
            freshness.confirm(nanoClock.getAsLong());
            return fresh;
        } catch (LineSenderSchemaException e) {
            if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                QwpSchemaResponse current = cursorSendLoop.peekSchema(key);
                if (current != null) {
                    deferFailedCheck(freshness, nowNanos, connectionEpoch);
                    return current;
                }
            }
            throw e;
        }
    }

    /**
     * Commits the current table's next row to the legacy contract. A buffer still
     * bound to an earlier batch's snapshot is unbound so the legacy setters lay out
     * its columns afresh.
     */
    private QwpSchemaBinding selectLegacyContract() {
        if (currentTableBuffer.getSchemaBinding() != null) {
            unbindCurrentTableBuffer();
        }
        return null;
    }

    /**
     * Binds the row-less current table buffer to {@code latest}. A buffer that has
     * been bound before, or that a flushed legacy batch left with a column layout
     * ({@link QwpTableBuffer#reset()} keeps columns), cannot take a new binding in
     * place; {@link QwpTableBuffer#clear()} drops both before rebinding.
     */
    private QwpSchemaBinding installSchemaBinding(QwpSchemaResponse latest) {
        if (currentTableBuffer.getSchemaBinding() != null || currentTableBuffer.getColumnCount() != 0) {
            unbindCurrentTableBuffer();
        }
        return new QwpSchemaBinding(currentTableBuffer, latest);
    }

    /**
     * Drops the row-less current table buffer's binding and column layout so the
     * next contract lays it out afresh.
     */
    private void unbindCurrentTableBuffer() {
        assert currentTableBuffer.getRowCount() == 0 : "table buffer unbound under pending rows";
        currentTableBuffer.clear();
        currentTableBufferSnapshotBytes = 0;
        cachedTimestampColumn = null;
        cachedTimestampNanosColumn = null;
        currentTableBuffer.getSchemaFreshness().clearRecheckDue();
    }

    // Single home of the row-failure policy: roll the whole row back, then verify
    // known-column rejections against ACK-updated cache or a 1/s bounded DESCRIBE.
    // When the offending column changed or disappeared (or the table became missing
    // or too large), mark the table to flush old pending rows on the next row and
    // throw SCHEMA_CHANGED so the caller can retry without losing data.
    private RuntimeException onRowFailure(Throwable e) {
        QwpTableBuffer tableBuffer = currentTableBuffer;
        QwpSchemaBinding binding = tableBuffer != null ? tableBuffer.getSchemaBinding() : null;
        int rejectedColumnIndex = -1;
        if (binding != null) {
            rejectedColumnIndex = binding.getRejectedColumnIndex();
            binding.clearRejectedColumnIndex();
        }
        rollbackRow();
        invalidateRowContract();
        if (e instanceof Error) {
            throw (Error) e;
        }
        if (e instanceof LineSenderSchemaException && binding != null && rejectedColumnIndex >= 0) {
            LineSenderSchemaException verified = verifySchemaOnRejection(tableBuffer, binding, rejectedColumnIndex);
            if (verified != null) {
                return verified;
            }
        }
        return (RuntimeException) e;
    }

    private LineSenderSchemaException verifySchemaOnRejection(
            QwpTableBuffer tableBuffer,
            QwpSchemaBinding binding,
            int rejectedColumnIndex
    ) {
        CursorWebSocketSendLoop loop = cursorSendLoop;
        assert loop != null;
        QwpSchemaFreshness freshness = tableBuffer.getSchemaFreshness();
        String key = tableBuffer.getSchemaKey();
        QwpSchemaResponse cached = loop.peekSchema(key);
        if (cached != null && !binding.isColumnUnchangedIn(cached, rejectedColumnIndex)) {
            freshness.markPendingSchemaRefresh();
            return schemaChangedException(tableBuffer.getTableName(), binding.getColumnName(rejectedColumnIndex));
        }
        if (!loop.isWireUp() || isWireBacklogged() || !loop.isSchemaEnabled()) {
            freshness.onRowRejected();
            return null;
        }
        final long nowNanos = nanoClock.getAsLong();
        final long connectionEpoch = loop.getConnectionEpoch();
        if (!freshness.tryTakeRecheck(nowNanos, SCHEMA_RECHECK_MIN_INTERVAL_NANOS, connectionEpoch)) {
            return null;
        }
        final QwpSchemaResponse latest;
        try {
            latest = loop.revalidateSchema(key, schemaWaitMillis, true);
        } catch (LineSenderSchemaException lookupError) {
            if (lookupError.getReason() == LineSenderSchemaException.Reason.ACCESS_DENIED) {
                return lookupError;
            }
            deferFailedCheck(freshness, nowNanos, connectionEpoch);
            freshness.onRowRejected();
            return null;
        }
        freshness.confirmRecheck(nanoClock.getAsLong());
        if (!binding.isColumnUnchangedIn(latest, rejectedColumnIndex)) {
            freshness.markPendingSchemaRefresh();
            return schemaChangedException(tableBuffer.getTableName(), binding.getColumnName(rejectedColumnIndex));
        }
        return null;
    }

    private void deferFailedCheck(QwpSchemaFreshness freshness, long startNanos, long connectionEpoch) {
        long endNanos = nanoClock.getAsLong();
        freshness.deferCheck(endNanos, endNanos - startNanos, connectionEpoch);
    }

    private static LineSenderSchemaException schemaChangedException(String tableName, String columnName) {
        return new LineSenderSchemaException(
                LineSenderSchemaException.Reason.SCHEMA_CHANGED,
                tableName,
                columnName,
                "schema changed [reason=SCHEMA_CHANGED, table=" + tableName
                        + ", column=" + columnName
                        + ", detail=cached column schema is stale; retry the row]"
        );
    }

    /**
     * Milliseconds left of a saturated nanosecond budget, rounded up. Comparing
     * elapsed time against the budget cannot wrap, unlike an absolute deadline,
     * so a budget of Long.MAX_VALUE millis means no limit.
     */
    private static long remainingSchemaMillis(long startNanos, long budgetNanos) {
        long remaining = budgetNanos - (System.nanoTime() - startNanos);
        return remaining <= 0 ? 0 : 1L + (remaining - 1L) / 1_000_000L;
    }

    private void ensureNoInProgressRow() {
        if (currentTableBuffer != null && currentTableBuffer.hasInProgressRow()) {
            throw new LineSenderException(
                    "Cannot flush while row is in progress. "
                            + "Use sender.at(), sender.atNow(), or sender.cancelRow() first."
            );
        }
    }

    private boolean ensureRecoveredOrphanTailBarrier() {
        if (cursorEngine == null || !cursorEngine.isRecoveredOrphanTailBarrierPending()) {
            return true;
        }
        boolean isBlocking = cursorSendLoop == null || cursorSendLoop.getTerminalError() == null;
        if (publishRollbackFrame(isBlocking)) {
            cursorEngine.clearRecoveredOrphanTailBarrierPending();
            return true;
        }
        // Halted loop on a cap-full ring: never append a user frame behind an unprotected
        // orphan tail. During close(), if a custom handler already owns the terminal, abort
        // silently so close() does not double-signal; otherwise surface the terminal error.
        if (closed && errorDispatcher != null && errorDispatcher.hasDeliveredTerminalToCustomHandler()) {
            return false;
        }
        cursorSendLoop.checkError();
        return false;
    }

    /**
     * Flushes pending rows by encoding and sending them.
     * When all tables fit in a single message, the encoder produces one
     * WebSocket frame. When the encoded size exceeds {@code serverMaxBatchSize},
     * the method splits tables across multiple messages using
     * {@code FLAG_DEFER_COMMIT}: all but the last message carry the flag so
     * the server appends rows without committing, and the final message
     * triggers the commit.
     *
     * @param deferCommit when true, the message carries FLAG_DEFER_COMMIT
     *                    so the server appends rows but does not commit.
     *                    Used by auto-flush in transactional mode.
     * @param isAutoFlush true when a row triggered the flush: when the client
     *                    buffer cannot take it, a strict transaction keeps the
     *                    rows pending instead of throwing, and refuses the next
     *                    row.
     */
    private void flushPendingRows(boolean deferCommit, boolean isAutoFlush) {
        if (pendingRowCount <= 0) {
            return;
        }

        cachedTimestampColumn = null;
        cachedTimestampNanosColumn = null;

        int tableCount = collectNonEmptyTables();
        if (tableCount == 0) {
            clearPendingTables();
            pendingBytes = 0;
            pendingSymbolDictBytes = 0;
            currentTableBufferSnapshotBytes = currentTableBuffer == null
                    ? 0 : currentTableBuffer.getBufferedBytes();
            pendingRowCount = 0;
            firstPendingRowTimeNanos = 0;
            return;
        }
        if (tableCount > 0xffff) {
            throw new LineSenderException("too many table blocks in one QWP message [count=")
                    .put(tableCount).put("]");
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("Flushing pending rows [count={}, tables={}, defer={}]", pendingRowCount, tableCount, deferCommit);
        }

        readSchemaFlushClock(tableCount);
        ensureActiveBufferReady();
        if (!ensureRecoveredOrphanTailBarrier()) {
            return;
        }
        // In full-dict mode every frame is self-sufficient: it carries the whole
        // symbol dictionary from id 0 so orphan-drain / recovery replay to a fresh
        // server never dangles a symbol id. In delta mode (memory-mode, and
        // file-mode store-and-forward once the persisted dictionary opened) each
        // frame carries only ids above sentMaxSymbolId; a reconnect re-registers
        // the dictionary via an I/O-thread catch-up frame before replay, so the
        // producer's monotonic baseline stays valid across the wire boundary.
        // Snapshot the volatile cap ONCE for this whole flush. The I/O thread lowers
        // serverMaxBatchSize on a mid-stream failover to a smaller-cap node
        // (applyServerBatchSizeLimit); if the dictionary pre-registration, the split
        // pre-flight and the publish loop re-read the field independently, a failover
        // between them would size frames against different caps -- breaking the
        // all-or-nothing guarantee. They all use this snapshot; the next flush picks
        // up the new cap.
        int cap = serverMaxBatchSize;
        int deltaBaseline = symbolDeltaBaseline();
        int combinedBodyStart = encodeCombinedFrame(tableCount, deferCommit, deltaBaseline);
        int messageSize = encoder.finishMessage();

        // The client buffer holds a transaction's frames until the server commits it,
        // so it cannot trim them to make room. Before any frame of this flush reaches
        // the ring, check that the buffer holds the flush beside them.
        if (transactional && cursorEngine != null) {
            if (strictTransactional) {
                // A strict transaction must be able to commit as one: refuse a flush
                // the client buffer could not hold together with the commit that has
                // to follow it.
                if (!hasTransactionRoom(cap, deltaBaseline, messageSize, deferCommit)) {
                    if (deferCommit) {
                        txnBufferFull = true;
                        invalidateRowContract();
                        if (isAutoFlush) {
                            // The rows stay pending, the one that triggered this flush
                            // included, and the room kept for the commit holds them. The
                            // next row is refused, so a refused row is never part of the
                            // transaction, as at the server's row limit.
                            return;
                        }
                    }
                    throw transactionTooLargeForClientBuffer("so the flush was not sent");
                }
            } else if (txnSimSegments > 0 && !hasTransactionRoom(cap, deltaBaseline, messageSize, deferCommit)) {
                // transaction=on commits in parts instead: commit the frames already
                // sent, which lets the buffer trim them, and send this flush as the
                // start of the next part. A flush that does not fit even alone goes
                // out as it is.
                commitTransactionPart();
                // The commit frame went through the encoder: encode the batch again.
                combinedBodyStart = encodeCombinedFrame(tableCount, deferCommit, deltaBaseline);
                messageSize = encoder.finishMessage();
            }
        }

        // Full-dict over-cap fallback. A full-dictionary frame carries the whole
        // dictionary from id 0, so its fixed overhead grows with lifetime symbol
        // cardinality: eventually the section alone fills the cap, and before that
        // the section plus a table body pushes every split frame over it. Either
        // way the split's pre-flight would reject a batch that IS shippable, and
        // reset() cannot shrink a dictionary. Move the section into its own
        // DEFERRED, table-less chunk frames and re-encode the batch against the
        // resulting empty delta.
        //
        // Publishing happens HERE and nowhere earlier, which is what keeps the
        // flush all-or-nothing. An earlier revision pre-registered the chunks
        // before the bodies were sized, so an oversized table left them stranded
        // on the ring -- and because the split's throw RETAINS the batch by
        // design, and its message invites the caller to retry, every retry
        // published the whole dictionary again onto a ring whose ack watermark
        // was frozen (the server withholds the ack for a deferred frame until
        // its group commits, so trim could never free them). The
        // splitFramesFit(currentBatchMaxSymbolId) guard below is the proof that
        // chunking will actually make the batch shippable, so nothing is ever
        // published for a batch that then throws.
        //
        // The re-encode is required, not just a baseline switch inside the split:
        // publishing a chunk resets the encoder buffer the split's staged body
        // slices live in (beginMessage calls buffer.reset()).
        // splitFramesFit only proves the batch is SHIPPABLE once chunked. It says
        // nothing about whether the frames that follow will actually publish:
        // sealAndSwapBuffer throws on a buffer-recycle timeout and on appendBlocking's
        // backpressure deadline (the ring at sf_max_total_bytes), and neither is
        // reachable from a size check. Once a chunk is on the ring the flush owns a
        // commit debt that only its own data frame closes, so track that and close it
        // on any failure below -- outside transactional mode only: there the group is
        // the caller's open transaction, which its flush() commits and its rollback()
        // or reset() discards.
        boolean dictionaryChunksAwaitCommit = false;
        if (cap > 0 && messageSize > cap
                && !deltaDictEnabled && currentBatchMaxSymbolId > deltaBaseline
                && !splitFramesFit(cap, deltaBaseline)
                && splitFramesFit(cap, currentBatchMaxSymbolId)) {
            publishDictionaryChunks(cap, deltaBaseline + 1, currentBatchMaxSymbolId);
            dictionaryChunksAwaitCommit = true;
            deltaBaseline = currentBatchMaxSymbolId;
            combinedBodyStart = encodeCombinedFrame(tableCount, deferCommit, deltaBaseline);
            messageSize = encoder.finishMessage();
        }
        try {
            QwpBufferWriter buffer = encoder.getBuffer();

            if (cap > 0 && messageSize > cap) {
                // Keep the completed combined frame staged in the encoder while the
                // split path copies its delta entries and table-body slices.
                flushPendingRowsSplit(deferCommit, combinedBodyStart, cap, deltaBaseline);
                return;
            }

            // Write-ahead: durably persist this frame's new symbols BEFORE it is
            // published, so a recovered/orphan-drained slot can always rebuild the
            // dictionary the (non-self-sufficient) delta frame references. No-op in
            // memory mode and when the frame introduces no new symbols.
            persistNewSymbolsBeforePublish();
            activeBuffer.ensureCapacity(messageSize);
            activeBuffer.write(buffer.getBufferPtr(), messageSize);
            activeBuffer.incrementRowCount();
            sealAndSwapBuffer();
            // The frame carrying ids up to currentBatchMaxSymbolId is now on the ring;
            // advance the delta baseline so the next frame ships only newer ids.
            advanceSentMaxSymbolId();

            if (!deferCommit) {
                lastCommitBoundaryFsn = cursorEngine.publishedFsn();
            }
            accountTransactionRows(deferCommit);

            recordSchemaFramesAfterFlush();
            resetTableBuffersAfterFlush();
        } catch (Throwable t) {
            if (dictionaryChunksAwaitCommit && !transactional) {
                commitOrphanedDictionaryChunks(t);
            }
            throw t;
        }
    }

    /**
     * Encodes the staged batch as one combined frame at {@code deltaBaseline}:
     * begins the message, appends every non-empty table, and records each table's
     * encoded body length in {@code splitFrameBodyBytes} (when the batch needs
     * splitting, those lengths delimit immutable body slices in the combined
     * encoder buffer for direct frame assembly; the capture is a couple of int ops
     * per table on the common path). The caller finishes the message; calling
     * again re-encodes from scratch, since beginMessage resets the encoder buffer.
     *
     * @return the buffer position where the first table body starts
     */
    private int encodeCombinedFrame(int tableCount, boolean deferCommit, int deltaBaseline) {
        encoder.setDeferCommit(deferCommit);
        encoder.beginMessage(tableCount, globalSymbolDictionary,
                deltaBaseline, currentBatchMaxSymbolId);
        splitFrameBodyBytes.clear();
        int combinedBodyStart = encoder.getBuffer().getPosition();
        int bodyStart = combinedBodyStart;
        for (int i = 0; i < tableCount; i++) {
            QwpTableBuffer tableBuffer = flushTableBuffers.getQuick(i);

            if (LOG.isDebugEnabled()) {
                LOG.debug("Encoding table [name={}, rows={}, batchMaxId={}]",
                        flushTableNames.getQuick(i), tableBuffer.getRowCount(), currentBatchMaxSymbolId);
            }

            encoder.addTable(tableBuffer);
            int bodyEnd = encoder.getBuffer().getPosition();
            splitFrameBodyBytes.add(bodyEnd - bodyStart);
            bodyStart = bodyEnd;
        }
        return combinedBodyStart;
    }

    /**
     * Whether every per-table split frame of the staged batch fits {@code cap}
     * when sized at {@code baseline}. Mirrors flushPendingRowsSplit's pre-flight
     * in full-dict mode, where the baseline never advances across frames. Only
     * two baselines are legal: the staged message's own, and
     * {@code currentBatchMaxSymbolId} (an empty delta, which getSplitMessageSize
     * sizes without consulting staged state).
     */
    private boolean splitFramesFit(int cap, int baseline) {
        for (int i = 0, n = splitFrameBodyBytes.size(); i < n; i++) {
            if (encoder.getSplitMessageSize(
                    splitFrameBodyBytes.getQuick(i), baseline, currentBatchMaxSymbolId) > cap) {
                return false;
            }
        }
        return true;
    }

    /**
     * Splitting path: the full batch exceeds serverMaxBatchSize, so
     * flushPendingRows() delegates here. Each non-empty table gets its
     * own message. All messages except the last carry FLAG_DEFER_COMMIT
     * so the server appends rows without committing until the final
     * message arrives.
     * <p>
     * The frames reach the ring one at a time, so a publish can fail partway:
     * {@link #sealAndSwapBuffer()} can throw on frame k&gt;1, for example at a
     * backpressure deadline or for a frame that fits the cap but not a
     * store-and-forward segment. So each
     * frame that reaches the ring moves its table out of the batch at once and, when
     * deferred, into the open transaction, and a failure leaves every row in exactly
     * one place:
     * <ul>
     *   <li>tables 1..k-1 are on the ring, in the open deferred group that
     *   sealAndSwapBuffer() recorded, and counted in the transaction;</li>
     *   <li>tables k..n stay in the batch.</li>
     * </ul>
     * The next flush sends only tables k..n, and its last frame commits the group,
     * so every row commits once. rollback() and reset() find the group open and
     * publish the rollback frame, which discards tables 1..k-1, and they discard
     * tables k..n with the batch. The symbol dictionary stays consistent on either
     * path: the first frame carried the batch's new symbols and advanced the
     * baseline, so the next flush sends an empty delta and the write-ahead persist
     * is a {@code pd.size()} no-op.
     *
     * @param deferCommit when true, ALL messages (including the last)
     *                    carry FLAG_DEFER_COMMIT. When false, only the
     *                    last message omits the flag.
     */
    private void flushPendingRowsSplit(
            boolean deferCommit,
            int combinedBodyStart,
            int cap,
            int deltaBaseline
    ) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Splitting flush across multiple messages [serverMaxBatchSize={}, defer={}]", cap, deferCommit);
        }

        // Collect non-empty table indices so we know which is last, AND pre-flight
        // every split frame's size BEFORE publishing any of them. The split hands
        // frames to the ring one at a time (all but the last deferred -- appended but
        // uncommitted); if a later table's frame were only found oversized
        // mid-publish, the already-published prefix would strand on the ring, a
        // subsequent commit would deliver it as a partial batch, and
        // resetTableBuffersAfterFlush would discard every source row -- a partial
        // commit the caller was told (by the throw) had failed. Checking all sizes up
        // front makes the split all-or-nothing: either every frame fits and all
        // publish, or none publish and we throw with nothing stranded.
        //
        // Each split frame's size is derived from the combined encode flushPendingRows
        // already performed. simBaseline mirrors the publish loop's baseline advance
        // (advanceSentMaxSymbolId), so each size equals the frame the staged-slice
        // assembler will build; this pass mutates no delta/persist state.
        int nonEmptyCount = flushTableBuffers.size();
        int simBaseline = deltaBaseline;
        for (int i = 0; i < nonEmptyCount; i++) {
            CharSequence tableName = flushTableNames.getQuick(i);
            int messageSize = encoder.getSplitMessageSize(
                    splitFrameBodyBytes.getQuick(i), simBaseline, currentBatchMaxSymbolId);
            if (messageSize > cap) {
                // The batch stays BUFFERED: this throw precedes every publish, and a
                // rejected flush must not silently discard the caller's rows (see
                // SelfSufficientFramesTest#testOversizedTableSplitStrandsNothing). So the
                // next flush() re-encodes and re-rejects the same batch until either the
                // reachable cap grows -- a failover to a larger-cap node, which is the
                // case retaining the rows exists to survive -- or the sender is closed,
                // which discards them. It cannot drain against a cap this table will
                // never fit, so say that here rather than let a caller read the repeat
                // rejections as a transient and keep appending to a batch that only
                // grows.
                // In FULL-DICT mode an over-cap dictionary has been handled upstream:
                // flushPendingRows' fallback moved the section into its own chunk frames
                // and re-encoded this batch against an empty delta, so reaching here means
                // a table BODY is what does not fit. In DELTA mode that fallback is gated
                // off -- publishing before persistNewSymbolsBeforePublish would break the
                // write-ahead ordering -- so the section can still be the half that does
                // not fit, and reset() alone does not shrink it: the next batch's delta
                // starts at the same sentMaxSymbolId+1 and spans up to whatever id it
                // references. Pick the remedy from which half actually exceeds the cap
                // rather than prescribing one that cannot work.
                int frameOverhead = encoder.getSplitMessageSize(
                        0, simBaseline, currentBatchMaxSymbolId);
                String remedy = frameOverhead > cap
                        ? "the symbol dictionary section alone exceeds the cap, so neither reset() "
                        + "nor smaller batches shrink it -- every later batch re-registers from the "
                        + "same id. Close this sender and build a new one to restart the id space, "
                        + "raise the server's maximum batch size, or use a varchar column instead of "
                        + "symbol for this data"
                        : "call reset() to discard the retained batch and keep this sender, close the "
                        + "sender to discard everything, or produce smaller batches";
                throw new BatchTooLargeForCapException("single table batch too large for server batch cap")
                        .put(" [table=").put(tableName)
                        .put(", messageSize=").put(messageSize)
                        .put(", dictionaryFrameBytes=").put(frameOverhead)
                        .put(", serverMaxBatchSize=").put(cap).put(']')
                        .put("; the batch is retained for retry and every flush() will "
                                + "reject it again until a larger-cap node is reached -- ")
                        .put(remedy);
            }
            // Mirror advanceSentMaxSymbolId: once the first frame ships the batch's
            // new ids, the remaining frames carry an empty delta above the baseline.
            if (deltaDictEnabled && currentBatchMaxSymbolId > simBaseline) {
                simBaseline = currentBatchMaxSymbolId;
            }
        }

        int tableBodyOffset = combinedBodyStart;
        // Mirrors simBaseline above and advanceSentMaxSymbolId below, so the frame
        // this loop assembles is byte-identical to the one the pre-flight sized.
        // Re-reading symbolDeltaBaseline() here instead would ignore the dictionary
        // pre-registration, which advances the baseline without touching
        // sentMaxSymbolId (full-dict mode never advances it).
        int frameBaseline = deltaBaseline;
        // Tables whose frames reached the ring.
        int sentTables = 0;
        try {
            for (int i = 0; i < nonEmptyCount; i++) {
                CharSequence tableName = flushTableNames.getQuick(i);

                boolean isLast = (i == nonEmptyCount - 1);
                boolean deferThis = deferCommit || !isLast;

                int tableBodyLength = splitFrameBodyBytes.getQuick(i);
                // Persist before touching activeBuffer. If the write-ahead fails, the
                // caller can retry with both the source rows and active microbatch
                // unchanged. The first frame carries the batch's new symbols; later
                // frames are no-ops once the baseline has advanced.
                persistNewSymbolsBeforePublish();
                ensureActiveBufferReady();
                // The combined encoder buffer remains immutable for the whole split.
                // Assemble this frame directly into the active microbatch: patched
                // header + staged delta bytes + the staged table-body slice. No row or
                // column is encoded a second time.
                int messageSize = encoder.copySplitMessage(
                        activeBuffer,
                        tableBodyOffset,
                        tableBodyLength,
                        deferThis,
                        frameBaseline,
                        currentBatchMaxSymbolId
                );
                tableBodyOffset += tableBodyLength;
                // The pre-flight pass above already verified every split frame fits the
                // cap, so none can be found oversized here -- which is what keeps this
                // loop from publishing (and stranding) a deferred prefix before an
                // oversized table. Both passes size against the SAME snapshot cap, so a
                // mid-flush failover cannot make them disagree; the assert therefore only
                // catches a genuine divergence between the pre-flight arithmetic and the
                // staged assembler (a future bug), not a cap race. It deliberately does NOT
                // reset+throw here, because by this point a prefix may already be on the ring.
                assert messageSize <= cap
                        : "split frame exceeded serverMaxBatchSize after pre-flight [table=" + tableName
                        + ", messageSize=" + messageSize + ", serverMaxBatchSize=" + cap + ']';

                activeBuffer.incrementRowCount();
                sealAndSwapBuffer();
                // The frame is on the ring, and sealAndSwapBuffer() recorded the group it
                // opened or closed. Its rows leave the batch now rather than after the
                // loop, so if a later frame fails to publish, the next flush does not send
                // them again and rollback() still discards them. The frame body was copied
                // from the encoder, so the table buffer is free to reset.
                QwpTableBuffer table = flushTableBuffers.getQuick(i);
                if (deferThis) {
                    accountTransactionTable(table);
                }
                table.reset();
                sentTables++;
                // Frame queued: advance so the next split frame's delta starts above
                // the ids this one just registered.
                advanceSentMaxSymbolId();
                if (deltaDictEnabled && currentBatchMaxSymbolId > frameBaseline) {
                    frameBaseline = currentBatchMaxSymbolId;
                }
            }
        } catch (Throwable t) {
            if (sentTables > 0) {
                keepUnsentTables(sentTables);
            }
            throw t;
        }

        encoder.setDeferCommit(false);
        if (!deferCommit) {
            // The last message of the split carried no defer flag -- it
            // committed the whole group.
            lastCommitBoundaryFsn = cursorEngine.publishedFsn();
            clearTransactionState();
        }
        recordSchemaFramesAfterFlush();
        // The loop emptied every table already.
        clearFlushedBatch();
    }

    /**
     * After a split that failed once the frames of its first {@code sentTables}
     * tables reached the ring, which also emptied those tables: makes the batch's
     * counters cover only the tables still in it. A split publishes no frame before
     * the first table's, so the batch's new symbols left with that frame. The byte
     * count, which only the byte trigger reads, is the unsent tables' buffered bytes:
     * a few bytes above the running count for a table that keeps empty column state
     * from an earlier flush, which can only make the trigger fire marginally early.
     */
    private void keepUnsentTables(int sentTables) {
        int rows = 0;
        long bytes = 0;
        for (int i = sentTables, n = flushTableBuffers.size(); i < n; i++) {
            QwpTableBuffer table = flushTableBuffers.getQuick(i);
            rows += table.getRowCount();
            bytes += table.getBufferedBytes();
        }
        pendingRowCount = rows;
        pendingBytes = bytes;
        pendingSymbolDictBytes = 0;
        // A row of the batch selected a table, and no row is in progress during a flush:
        // the snapshot is the current table's bytes, 0 when the split emptied it.
        assert currentTableBuffer != null;
        currentTableBufferSnapshotBytes = currentTableBuffer.getBufferedBytes();
        // Record schema frame freshness for the prefix that actually reached the ring
        // and drop the cached row contract so an implicit row on an emptied current
        // table re-resolves schema state and strict refusals.
        recordSchemaFramesAfterFlush(sentTables);
        invalidateRowContract();
    }

    /**
     * Creates the buffer of a table name the sender has no buffer for, and makes it
     * a spelling of the table whose name differs from it only in letter case, if the
     * sender has a buffer of one: the server counts the rows of every spelling as one
     * table's, and so must a strict transaction. Runs once per name.
     */
    private QwpTableBuffer newTableBuffer(String tableName) {
        QwpTableBuffer buffer = new QwpTableBuffer(tableName, this);
        tableBuffers.put(tableName, buffer);
        String lowerCaseName = buffer.getSchemaKey();
        int index = firstSpellings.keyIndex(lowerCaseName);
        if (index < 0) {
            firstSpellings.valueAtQuick(index).addSpelling(buffer);
        } else {
            firstSpellings.putAt(index, lowerCaseName, buffer);
        }
        return buffer;
    }

    /**
     * Reads the clock before the flush publishes, and only when a flushed table
     * consulted its schema: a sender on the legacy contract reads no clock here.
     */
    private void readSchemaFlushClock(int tableCount) {
        for (int i = 0; i < tableCount; i++) {
            if (flushTableBuffers.getQuick(i).getSchemaFreshness().isConsulted()) {
                schemaFlushNanos = nanoClock.getAsLong();
                return;
            }
        }
    }

    /**
     * Records the highest FSN this flush published against each flushed table
     * that consulted its schema, as of {@link #schemaFlushNanos}. A split flush
     * publishes a table's own frame earlier, but replies are cumulative, so the
     * reply covering the highest FSN also delivers that frame's feedback.
     */
    private void recordSchemaFramesAfterFlush() {
        recordSchemaFramesAfterFlush(flushTableBuffers.size());
    }

    private void recordSchemaFramesAfterFlush(int tableCount) {
        long frameFsn = -1L;
        long okFsn = -1L;
        for (int i = 0; i < tableCount; i++) {
            QwpSchemaFreshness freshness = flushTableBuffers.getQuick(i).getSchemaFreshness();
            if (freshness.isConsulted()) {
                if (frameFsn < 0) {
                    frameFsn = fsnEpochBase + cursorEngine.publishedFsn();
                    okFsn = schemaOkFsn();
                }
                freshness.onFramePublished(frameFsn, schemaFlushNanos, okFsn);
            }
        }
    }

    private boolean isLiveWireBacklogged() {
        CursorWebSocketSendLoop loop = cursorSendLoop;
        assert loop != null && cursorEngine != null;
        long publishedRaw = cursorEngine.publishedFsn();
        long ackedRaw = cursorEngine.ackedFsn();
        long sentRaw = Math.max(loop.getHighestSentFsn(), ackedRaw);
        long okRaw = Math.max(loop.getHighestOkFsn(), ackedRaw);
        long unsentFrames = publishedRaw > sentRaw ? publishedRaw - sentRaw : 0L;
        long epochBase = fsnEpochBase;
        long recycleFloor = lastRecycleDurableFsn;
        return sendBacklog.isBacklogged(
                backlogNanoClock.getAsLong(),
                toExternalFsn(okRaw, epochBase, recycleFloor),
                toExternalFsn(sentRaw, epochBase, recycleFloor),
                unsentFrames,
                loop.getConnectionEpoch()
        );
    }

    private boolean isWireBacklogged() {
        return cursorSendLoop.isCatchingUp() || isLiveWireBacklogged();
    }

    /**
     * Highest external FSN completed at the OK level or retired locally by the
     * cursor engine (e.g. a rolled-back or refused transaction whose rollback
     * frame is acknowledged locally rather than sent to the server), or -1.
     * {@link #sendBacklog} reads this so both server-OKed and locally-retired
     * frames drain the backlog monitor.
     */
    private long okFsn(long epochBase, long recycleFloor) {
        CursorWebSocketSendLoop loop = cursorSendLoop;
        long ok = loop != null ? loop.getHighestOkFsn() : -1L;
        long acked = cursorEngine != null ? cursorEngine.ackedFsn() : -1L;
        return toExternalFsn(Math.max(ok, acked), epochBase, recycleFloor);
    }

    /**
     * Highest external FSN the I/O loop has already written onto the wire or
     * retired locally, or -1. {@link #sendBacklog} reads this for deferred
     * frames so unsent send-queue bursts clear as soon as the frames leave the
     * client rather than waiting for a commit ACK.
     */
    private long sentFsn(long epochBase, long recycleFloor) {
        CursorWebSocketSendLoop loop = cursorSendLoop;
        long sent = loop != null ? loop.getHighestSentFsn() : -1L;
        long acked = cursorEngine != null ? cursorEngine.ackedFsn() : -1L;
        return toExternalFsn(Math.max(sent, acked), epochBase, recycleFloor);
    }

    /**
     * Highest external FSN the server acknowledged at the OK level, or -1. A
     * symbol-dictionary recycle restarts the engine's FSNs, and
     * {@link #lastRecycleDurableFsn} covers every frame of the retired epoch. The
     * producer thread runs the recycle, so it never reads a torn base and engine
     * pair. The loop is null between a recycle retiring it and the next connect,
     * which a flush on close can reach.
     */
    private long schemaOkFsn() {
        CursorWebSocketSendLoop loop = cursorSendLoop;
        long ok = loop != null ? loop.getHighestSchemaOkFsn() : -1L;
        return toExternalFsn(ok, fsnEpochBase, lastRecycleDurableFsn);
    }

    private static long toExternalFsn(long rawFsn, long epochBase, long recycleFloor) {
        return rawFsn < 0 ? recycleFloor : Math.max(recycleFloor, epochBase + rawFsn);
    }

    private void onSlotLockReleased() {
        slotLockReleased = true;
        Runnable listener = slotLockReleaseListener;
        if (listener != null) {
            listener.run();
        }
    }

    private void resetTableBuffersAfterFlush() {
        for (int i = 0, n = flushTableBuffers.size(); i < n; i++) {
            flushTableBuffers.getQuick(i).reset();
        }
        clearFlushedBatch();
    }

    /**
     * Ends the batch a flush published, once its tables are empty.
     */
    private void clearFlushedBatch() {
        // The next row lists its table again.
        clearPendingTables();
        // The next flush re-collects. setPos(0) rather than clear(), which fills the
        // whole backing array.
        flushTableNames.setPos(0);
        flushTableBuffers.setPos(0);
        currentBatchMaxSymbolId = -1;
        pendingBytes = 0;
        pendingSymbolDictBytes = 0;
        currentTableBufferSnapshotBytes = 0;
        pendingRowCount = 0;
        firstPendingRowTimeNanos = 0;
        invalidateRowContract();
        armIfEligible();
    }

    /**
     * Re-evaluates whether the symbol-dictionary recycle should be armed:
     * {@code resetEnabled} is on, the sender can actually rebuild ({@link
     * #engineRebuildFactory} is set and {@link #ownsCursorEngine}), AND
     * either the global dictionary has reached the effective bar
     * {@code max(resetThresholdSymbols, resetFloorSymbols)} distinct entries
     * or a caller requested a reset via {@link #resetSymbolDictionary()}.
     * Deliberately ignores {@code deltaDictEnabled} -- a producer degraded to
     * full self-sufficient frames still benefits from bounding its dictionary
     * size, and a manual request is honoured regardless of mode.
     * <p>
     * A sender that cannot rebuild -- no {@link #engineRebuildFactory} (every
     * public {@code QwpWebSocketSender.connect(...)} overload leaves it null
     * -- only {@code Sender.build()} installs one), or a cursor engine this
     * sender does not own ({@code setCursorEngine(engine, false)}'s contract:
     * the caller retains ownership, so closing it out from under them would
     * be a use-after-free from the caller's point of view) -- must never arm.
     * Neither does one whose slot's logical lock could not be taken at
     * recycle step 0 for a reason other than contention
     * ({@link #recycleSlotUnlockable}): a disk-mode swap never runs without
     * that lock.
     * Since the recycle feature is default-on and {@code
     * resetSymbolDictionary()} is a public advisory API, arming a sender with
     * no way to ever act on the request would leave {@code isResetArmed()}
     * reading true forever alongside a permanently-0 epoch counter,
     * misleading monitoring.
     * <p>
     * Called from two safe points only: the tail of
     * {@link #resetTableBuffersAfterFlush()} (no row in progress, this flush's
     * data already handed to the engine) and {@link #resetSymbolDictionary()}
     * when nothing is in flight ({@code pendingRowCount == 0}). Never from the
     * per-symbol registration path ({@link #getOrAddGlobalSymbol}) -- arming
     * mid-row or mid-encode would observe a dictionary size that has not yet
     * settled for this batch.
     * <p>
     * Arming is only ever triggered from {@code table(CharSequence)}'s
     * row-start hook: a producer that stops calling {@code table()}, or whose
     * {@code table()} calls never observe a drained ring, stays armed
     * indefinitely -- by design; see {@link Sender#resetSymbolDictionary()}'s
     * documented trigger contract. A pending resume ({@link #resumeRecycleIfPending()})
     * may still complete an already-triggered recycle from a later
     * {@code flush()}-driven {@code ensureConnected()} call, with no fresh
     * {@code table()} call involved.
     */
    private void armIfEligible() {
        boolean shouldArm = resetEnabled
                && engineRebuildFactory != null
                && ownsCursorEngine
                && !recycleSlotUnlockable
                && (globalSymbolDictionary.size() >= Math.max(resetThresholdSymbols, resetFloorSymbols)
                        || manualResetRequested);
        if (shouldArm && !resetArmed) {
            armedSinceNanos = System.nanoTime();
            starvationWaitDoneThisArm = false;
        }
        resetArmed = shouldArm;
    }

    /**
     * Recycle step 3's deferred-close await. A fully-drained engine close
     * normally completes inline ({@code isCloseCompleted()} true on return),
     * making this a single volatile read. When the SF worker was wedged in a
     * syscall past {@code SegmentManager}'s bounded join, the close instead
     * returned with the slot flock retained and its release deferred to the
     * worker's exit path -- exactly the transient disk stall the
     * deferred-close machinery exists to survive. Park (the same
     * {@code awaitAckedFsn}-shaped wait the starvation policy uses) until the
     * deferred cleanup confirms the release; each pass also re-arms the
     * shared flock-release retry driver for the close-ran-but-release-failed
     * case, mirroring {@link #isSlotLockReleased()}'s re-probe.
     * <p>
     * Exhausting {@link #recycleDeferredCloseMaxWaitMillis} throws; the
     * recycle stays pending ({@link RecycleResume#REBUILD}) and the next send
     * probes the close again. The budget is spent once per pending close: a
     * resume while the worker is still wedged rethrows without parking, so a
     * stalled worker costs the producer one bounded wait, not one per call.
     * Before throwing, hand the still-locked engine to {@link #retainedEngine}
     * so a pool re-probe ({@link #isSlotLockReleased()}) can still recover the
     * slot's capacity if the worker ever exits; once the sender is closed,
     * {@link #close()} re-attaches the release listener so the pool hears of
     * that exit at once.
     */
    private void awaitDeferredEngineClose(CursorSendEngine outgoing) {
        if (outgoing.isCloseCompleted()) {
            recycleDeferredCloseDeadlineNanos = Long.MIN_VALUE;
            return;
        }
        if (recycleDeferredCloseDeadlineNanos == Long.MIN_VALUE) {
            LOG.warn("symbol dictionary recycle waiting for a deferred engine close: the SF worker "
                    + "did not quiesce, so the slot lock is still held [maxWaitMillis={}]",
                    recycleDeferredCloseMaxWaitMillis);
            Runnable witness = deferredCloseParkWitness;
            if (witness != null) {
                witness.run();
            }
            recycleDeferredCloseDeadlineNanos = System.nanoTime()
                    + recycleDeferredCloseMaxWaitMillis * 1_000_000L;
        }
        // Same interrupt policy as maybeBlockForStarvedReset: clear per park
        // iteration, hand the flag back on every exit (the deadline throw and
        // the completed exit alike); the swap's remaining steps tolerate a
        // set flag.
        boolean wasInterrupted = false;
        try {
            while (!outgoing.isCloseCompleted()) {
                outgoing.ensureFlockReleaseRetryScheduled();
                if (System.nanoTime() >= recycleDeferredCloseDeadlineNanos) {
                    retainedEngine = outgoing;
                    slotLockReleased = false;
                    throw new LineSenderException("symbol dictionary recycle could not yet reclaim "
                            + "its slot: the engine's deferred close did not release the "
                            + "slot lock within " + recycleDeferredCloseMaxWaitMillis
                            + " ms (SF worker stalled); the recycle stays pending and is retried "
                            + "on the next send");
                }
                java.util.concurrent.locks.LockSupport.parkNanos(50_000L);
                wasInterrupted |= Thread.interrupted();
            }
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
        recycleDeferredCloseDeadlineNanos = Long.MIN_VALUE;
    }

    /**
     * Closes the outgoing I/O loop with the flag treatment {@link #close()}
     * gives its own loop-close join: a flag already set would make the
     * shutdown-latch await report a failed stop after 0 ms, so it is cleared
     * for the join and put back after, whatever the outcome. An interrupt
     * that arrives during the join still takes the loop's failed-stop
     * branch. Only the join is covered; the recycle's two parks (the
     * starvation wait before it, the deferred-close wait after it) clear
     * and hand the flag back the same way themselves.
     */
    private void closeLoopInterruptNeutral(CursorWebSocketSendLoop loop) {
        final boolean carried = Thread.interrupted();
        try {
            loop.close();
        } finally {
            if (carried) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * {@link #closeLoopInterruptNeutral} for recycle step 2: stops the loop
     * through {@link CursorWebSocketSendLoop#closeIfLinkUp()}, so it returns
     * {@code false}, with nothing done, once the I/O thread has begun a
     * connect walk.
     */
    private boolean closeLoopIfLinkUpInterruptNeutral(CursorWebSocketSendLoop loop) {
        final boolean carried = Thread.interrupted();
        try {
            return loop.closeIfLinkUp();
        } finally {
            if (carried) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void closeRecoveredEngine(CursorSendEngine recovered) {
        recyclePendingOutgoing = recovered;
        try {
            recovered.close(recycleSlotLock == null);
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            LOG.warn("recovered engine close reported a failure during the symbol dictionary "
                    + "recycle; deferring to the close-completion probe", t);
        }
        awaitDeferredEngineClose(recovered);
        recyclePendingOutgoing = null;
        retainedEngine = null;
    }

    /**
     * The recycle's tail: await the outgoing engine's (possibly deferred)
     * close, rebuild a fresh engine on the emptied slot, and only then
     * commit the swap -- roll the FSN base, install the fresh dictionary,
     * advance the counter, wire the engine, reconnect. Every phase before
     * the commit is idempotent, so both {@link #recycleForDictReset()} and a
     * REBUILD resume run this; a transient throw leaves
     * {@code recycleResume == REBUILD} for the next attempt. Only a rebuild
     * that recovered UNACKED frames -- a genuine breach of the barrier's
     * everything-acked proof -- latches {@link #recycleFailure}.
     */
    private void completeRecycleRebuild(int dictSizeAtSwap, long startNanos) {
        CursorSendEngine outgoing = recyclePendingOutgoing;
        if (outgoing != null) {
            awaitDeferredEngineClose(outgoing); // throws transient while wedged
            recyclePendingOutgoing = null;
            retainedEngine = null;
        }
        // The rebuild below takes the slot flock again; a stale true (an
        // isSlotLockReleased() re-probe of the outgoing engine while the
        // recycle stayed pending) no longer describes this sender's state.
        slotLockReleased = false;
        // Replace the dictionary, don't clear(). Allocated before anything
        // acquires the slot, so an allocation failure leaves nothing to unwind.
        GlobalSymbolDictionary fresh = new GlobalSymbolDictionary(Math.max(dictSizeAtSwap, 64));
        // step 4: rebuild the engine on the now-empty slot.
        CursorSendEngine rebuilt = rebuildEngineOrAbandon(
                "symbol dictionary recycle could not rebuild its engine; retried on the next send");
        if (rebuilt.wasRecoveredFromDisk()) {
            // The outgoing close's empties-the-slot contract can miss
            // benignly: a transiently failed segment unlink retains the ack
            // watermark, and the SF design is that the NEXT engine on the
            // slot recovers those segments as fully acked and retries the
            // unlink on its own close. Heal by doing exactly that. Only a
            // recovery holding UNACKED frames is a genuine breach: latch.
            if (rebuilt.publishedFsn() > rebuilt.ackedFsn()) {
                throw latchRecycleBreach(rebuilt, dictSizeAtSwap);
            }
            closeRecoveredEngine(rebuilt); // fully drained: retries the segment unlink
            rebuilt = rebuildEngineOrAbandon(
                    "symbol dictionary recycle could not rebuild its engine after healing "
                            + "leftover acked segments; retried on the next send");
            if (rebuilt.wasRecoveredFromDisk()) {
                // Re-check: a breach the first pass could not see (the heal's
                // close reshaped what recovery finds) must latch here too,
                // otherwise it loops forever behind a resumable "acked" message.
                if (rebuilt.publishedFsn() > rebuilt.ackedFsn()) {
                    throw latchRecycleBreach(rebuilt, dictSizeAtSwap);
                }
                closeRecoveredEngine(rebuilt);
                throw new LineSenderException(
                        "symbol dictionary recycle keeps recovering leftover acked segments "
                                + "(slot cleanup not durable yet); retried on the next send");
            }
        }
        // The fresh engine holds the slot's directory flock, so the logical
        // lock has done its job: no colliding build() could land between the
        // outgoing close and here. Release it ahead of the commit block.
        releaseRecycleSlotLock();
        // COMMIT (steps 5 + 6): pure producer-side state, and nothing below
        // can throw. Step 5 rolls the external FSN base past every FSN the
        // outgoing epoch handed out (the -1 no-publish case adds 0); it must
        // run with cursorSendLoop == null, which step 2 guarantees and the
        // step-7 reconnect below only undoes afterwards.
        rollFsnEpochBase(recyclePendingLastPublishedFsn);
        globalSymbolDictionary = fresh;
        sentMaxSymbolId = -1;
        recoveredTailMirrorMaxSymbolId = -1;
        currentBatchMaxSymbolId = -1;
        lastCommitBoundaryFsn = -1L;
        symbolDictEpoch++;
        resetArmed = false;
        manualResetRequested = false;
        // Anti-thrash floor: see resetFloorSymbols. max() keeps "never lowered"
        // true for the manual valve too: resetSymbolDictionary() bypasses the
        // size gate in armIfEligible, so its swap can run at a dictionary far
        // below the floor, and 2 x that size would otherwise re-open the
        // doubling ladder the floor exists to close.
        resetFloorSymbols = Math.max(resetFloorSymbols, Math.min(dictSizeAtSwap * 2,
                QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE / 2));
        // Deliberately re-derived (not carried over): the healing half
        // of the recycle contract -- a sender that degraded to full
        // frames heals back into delta mode once the underlying fault
        // clears; a persistent fault just degrades the fresh engine
        // again on its first append (SymbolDictRecycleHealingTest).
        deltaDictEnabled = rebuilt.isDeltaDictEnabled();
        rebuilt.adoptCounters(counters);
        rebuilt.setAckStateListener(ackWaiters::signal);
        cursorEngine = rebuilt;
        ownsCursorEngine = true;
        cursorEngine.setSlotLockReleaseListener(this::onSlotLockReleased);
        recycleResume = RecycleResume.NONE;
        recyclePendingLastPublishedFsn = -1L;
        // step 7: reconnect (the swap has already committed).
        // hasInitialConnectRun forces ensureConnected's ASYNC branch here, so
        // the deferred socket connect never parks the producer thread; the
        // loop retries indefinitely on the I/O thread, and a failed setup
        // here leaves a coherent, merely-disconnected sender that is retried
        // by the next sendRow()'s ensureConnected().
        try {
            ensureConnected();
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            LOG.warn("symbol dictionary swap committed but starting its deferred reconnect "
                            + "failed; sender stays disconnected on the fresh epoch and retries "
                            + "the setup on the next send [epoch={}, dictSizeAtSwap={}]",
                    symbolDictEpoch, dictSizeAtSwap, t);
            if (t instanceof LineSenderException) {
                throw (LineSenderException) t;
            }
            throw new LineSenderException(t).put("symbol dictionary recycle reconnect failed");
        }
        LOG.info("symbol dictionary recycled [epoch={}, dictSizeAtSwap={}, pauseMicros={}]",
                symbolDictEpoch, dictSizeAtSwap, (System.nanoTime() - startNanos) / 1000L);
    }

    /**
     * True once every FSN this engine has published has also been
     * server-acknowledged (or nothing has been published yet). The barrier
     * {@link #recycleForDictReset()} waits for: the swap tears the cursor
     * engine down, so it must never run while a frame is still in flight.
     * <p>
     * Read order matters: {@code publishedFsn} (producer-written, cannot move
     * during this call -- we ARE the producer) first, then {@code ackedFsn}
     * (monotone, I/O-thread-written) second. Reading them in the other order
     * could observe a published advance without its matching ack and falsely
     * report drained.
     */
    private boolean isRingDrained() {
        long published = cursorEngine.publishedFsn();
        return published < 0 || cursorEngine.ackedFsn() >= published;
    }

    /**
     * The recycle's one non-resumable verdict: a rebuild recovered UNACKED
     * frames from the slot the outgoing engine's fully-drained close was
     * supposed to have emptied, so the producer's fresh dictionary and the
     * slot's on-disk state have genuinely diverged. Latches
     * {@link #recycleFailure}, disposes the rebuilt engine, and always throws
     * -- the declared return type only lets callers write
     * {@code throw latchRecycleBreach(...)}.
     */
    private RuntimeException latchRecycleBreach(CursorSendEngine rebuilt, int dictSizeAtSwap) {
        LineSenderException breach = new LineSenderException(
                "symbol dictionary recycle rebuilt on a slot holding unacknowledged "
                        + "frames: the outgoing engine's fully-drained close contract "
                        + "was breached");
        recycleFailure = breach;
        ackWaiters.signal(); // parked monitor threads re-check the latch
        recycleResume = RecycleResume.NONE;
        try {
            rebuilt.close(recycleSlotLock == null);
        } catch (Error e) {
            throw e;
        } catch (Throwable ignored) {
            // terminal either way; the retained-engine probe below covers a deferred close
        }
        if (!rebuilt.isCloseCompleted()) {
            retainedEngine = rebuilt;
            slotLockReleased = false;
        }
        // Terminal, but the slot is not held hostage: a successor sender on
        // this slot recovers the frames the breach found.
        releaseRecycleSlotLock();
        LOG.error("symbol dictionary recycle failed; sender is now terminal "
                + "[epoch={}, dictSizeAtSwap={}]", symbolDictEpoch, dictSizeAtSwap, breach);
        throw breach;
    }

    /**
     * Starvation policy: when the ring is NOT drained at arming time, waits
     * out an opportunistic window before giving up for this armed window.
     * Refuses (returns immediately) in three cases: {@code resetMaxWaitMillis
     * <= 0} (blocking disabled), a wait already ran for this arm cycle
     * ({@link #starvationWaitDoneThisArm} -- at most one blocking wait per
     * armed window), or a deferred-commit group is open
     * ({@link #hasDeferredMessages}). That last guard is a data-safety
     * requirement, not an optimisation: the server withholds acks for
     * {@code FLAG_DEFER_COMMIT} frames by design until the closing commit
     * lands, and this producer thread is the only one that could ever send
     * that commit -- blocking here would just run out the clock every time,
     * while starving the caller of the thread it needs to actually close the
     * group.
     * <p>
     * Otherwise waits (parked, {@code awaitAckedFsn}-shaped) until either the
     * ring drains -- in which case the recycle runs synchronously before
     * returning, unless {@link #recycleForDictReset()} step 0 or step 2 backs
     * out (the slot's logical lock is contended or cannot be taken, or the
     * I/O loop has begun a reconnect meanwhile) -- or
     * {@code resetMaxWaitMillis} elapses from THIS call, in
     * which case it gives up, counts the timeout, and leaves
     * {@link #resetArmed} set so a later drained {@link #table(CharSequence)}
     * call can still recycle opportunistically.
     */
    private void maybeBlockForStarvedReset() {
        if (resetMaxWaitMillis <= 0 || starvationWaitDoneThisArm) {
            return;
        }
        if (hasDeferredMessages) {
            return;
        }
        if (System.nanoTime() - armedSinceNanos < resetMaxWaitMillis * 1_000_000L) {
            return;
        }
        starvationWaitDoneThisArm = true;
        long deadlineNanos = System.nanoTime() + resetMaxWaitMillis * 1_000_000L;
        // parkNanos returns immediately while the thread's interrupt flag is
        // set. Clear the flag each time a park returns so the wait keeps its
        // time budget instead of busy-spinning, and hand it back on every
        // exit: the recycle never consumes the caller's interrupt (the
        // loop-close join clears and restores a carried flag itself).
        boolean wasInterrupted = false;
        try {
            while (!isRingDrained()) {
                cursorEngine.checkDurability();
                if (cursorSendLoop != null) {
                    cursorSendLoop.checkError();
                }
                checkConnectionError();
                if (System.nanoTime() >= deadlineNanos) {
                    symbolDictResetStarvationTimeouts++;
                    LOG.warn("symbol dictionary reset starved: backlog not drained within {} ms; "
                            + "staying armed", resetMaxWaitMillis);
                    return;
                }
                java.util.concurrent.locks.LockSupport.parkNanos(50_000L);
                wasInterrupted |= Thread.interrupted();
            }
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
        recycleForDictReset();
    }

    /**
     * Evaluates whether the barrier in {@link #table(CharSequence)} may run
     * the symbol-dictionary recycle right now. Only ever called with
     * {@link #resetArmed} true -- {@link #armIfEligible()} already refused to
     * arm a sender that cannot rebuild.
     * <p>
     * Refuses when there is producer-side state the swap cannot safely tear
     * down: no connection yet (a V4 sender that has never sent is never
     * pre-connected here), a flush in flight ({@code pendingRowCount != 0}),
     * or a row under construction. Also refuses while the I/O loop is between
     * connections ({@link CursorWebSocketSendLoop#isLinkUp()}): step 2's loop
     * close cancels a live socket in milliseconds, but a reconnect blocked in
     * a hostname resolve or a credential pull ignores the cancel and would
     * hold the caller for the join budget, so the recycle stays armed and
     * runs at the first drained barrier after the reconnect. That check is
     * only a pre-check -- a drop can start the reconnect at any moment after
     * it, the starvation wait included -- so step 2 stops the loop through
     * {@link CursorWebSocketSendLoop#closeIfLinkUp()}, which refuses
     * atomically once the reconnect has begun and leaves the recycle armed
     * the same way. Otherwise
     * proceeds to the ring-drained check: if the backlog is empty, recycle
     * immediately; if not, defer to {@link #maybeBlockForStarvedReset()}'s
     * starvation-wait policy instead of blocking the caller indefinitely here.
     */
    private void maybeRecycleForDictReset() {
        if (!connected
                || pendingRowCount != 0
                || (currentTableBuffer != null && currentTableBuffer.hasInProgressRow())) {
            return;
        }
        final CursorWebSocketSendLoop loop = cursorSendLoop;
        if (loop == null || !loop.isLinkUp()) {
            return;
        }
        if (isRingDrained()) {
            recycleForDictReset();
        } else {
            maybeBlockForStarvedReset();
        }
    }

    /**
     * Step-4 rebuild, and the REBUILD resume's retry of it, under the logical
     * slot lock step 0 took. Every failure abandons to the resume point and the
     * next send retries; there is deliberately no in-place retry loop. A
     * sibling sender's startup orphan drainer (drain_orphans=on, same sf_dir)
     * can hold this slot's logical lock for the microseconds between taking it
     * and finding no segment files: that collision lands at step 0, before
     * any teardown, where it defers the recycle to the next drained barrier.
     */
    private CursorSendEngine rebuildEngineOrAbandon(String message) {
        try {
            return engineRebuildFactory.rebuild(userErrorHandler());
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            throw new LineSenderException(t).put(message);
        }
    }

    /**
     * Releases the logical slot lock a recycle holds across its swap, if any.
     * {@link SlotLock#close()} never throws: an unconfirmed unlock is retained
     * on the lock's process-wide retry list and driven by the next acquire.
     */
    private void releaseRecycleSlotLock() {
        SlotLock lock = recycleSlotLock;
        if (lock != null) {
            recycleSlotLock = null;
            lock.close();
        }
    }

    /**
     * The symbol-dictionary recycle swap. Runs synchronously on the producer
     * thread from the {@link #table(CharSequence)} barrier, once
     * {@link #maybeRecycleForDictReset()} has proven the ring is drained.
     * Eight steps, strictly ordered (step 0 takes the slot's logical lock; a
     * contention there leaves the recycle armed for the next drained barrier,
     * and any other failure to take it stops this sender arming -- either
     * way nothing is torn down and the caller's row proceeds):
     * <ol>
     *   <li>Snapshot the outgoing epoch's last published (raw) FSN.</li>
     *   <li>Close and null the cursor I/O loop -- joins the I/O thread and
     *       closes the WebSocket client -- but only while its link is still up
     *       ({@link CursorWebSocketSendLoop#closeIfLinkUp()}); once the I/O
     *       thread has begun a reconnect, the recycle gives back a step-0 lock
     *       it took and returns still armed, nothing torn down. A loop that
     *       latched a terminal error while it was stopping is kept and its
     *       error thrown instead ({@link #retireStoppedLoop()}), again after
     *       giving back a step-0 lock this call took.
     *       {@code hasLoopEverConnected} is read
     *       only AFTER {@code close()} returns: the join makes even an
     *       ASYNC-initial sender's connect (observed only by the I/O thread,
     *       never by {@code ensureConnected}'s {@code client != null} branch)
     *       final by then.</li>
     *   <li>Clear {@code connected} -- the sender must not claim connectivity
     *       once its engine is coming down -- then fully-drained close of the
     *       outgoing cursor engine. Everything was proven acked by the
     *       barrier, so the close empties the slot; it does NOT reclaim the
     *       parent-anchored logical slot lock, because this sender took that
     *       lock before step 2 ({@link #recycleSlotLock}) and holds it until
     *       the rebuilt engine owns the slot's directory flock, so a colliding
     *       {@code build()} on the same slot fails fast for the whole swap.
     *       Awaits the (possibly deferred) release of the directory flock --
     *       see below.</li>
     *   <li>Rebuild the cursor engine on the now-empty slot via
     *       {@link #engineRebuildFactory}, the identical construct path
     *       {@code Sender.build()} uses. A rebuild that recovers fully-acked
     *       leftovers heals the slot (closes that engine, which retries the
     *       unlink, and rebuilds); one that recovers unacknowledged frames
     *       proves the outgoing close's empties-the-slot contract was
     *       breached and latches the sender terminal.</li>
     *   <li>Roll {@link #fsnEpochBase} past every FSN the outgoing epoch ever
     *       handed out. Must run with {@code cursorSendLoop == null} (step 2
     *       already guarantees this -- see {@link #rollFsnEpochBase}'s
     *       precondition).</li>
     *   <li>Producer-side swap COMMIT -- only now that a fresh engine stands
     *       on the emptied slot: a fresh {@link GlobalSymbolDictionary}
     *       (replaced, not cleared -- nothing else retains the old instance),
     *       both symbol-id watermarks reset, {@code lastCommitBoundaryFsn}
     *       reset (it held a raw old-epoch FSN that does not survive the
     *       roll), the epoch counter advanced, the arming flags consumed,
     *       the anti-thrash floor raised, {@code deltaDictEnabled}
     *       re-derived from the fresh engine (the healing half of the
     *       recycle contract -- see
     *       {@link #disableDeltaDict}), and the fresh engine's
     *       slot-lock-release listener rewired, mirroring (not calling)
     *       {@link #setCursorEngine} -- that method's guards refuse a second
     *       engine.</li>
     *   <li>Reconnect: {@link #ensureConnected()} builds a fresh I/O loop
     *       against the rolled {@link #fsnEpochBase} and defers the socket
     *       connect itself to the I/O thread.</li>
     * </ol>
     * This method runs steps 1-3 and hands steps 4-7 to
     * {@link #completeRecycleRebuild(int, long)}. The producer-visible swap
     * (dictionary, epoch) commits only once a fresh engine stands on
     * the emptied slot, and a throw before that point no longer kills the
     * sender: every frame that existed before this call was already proven
     * acked, so nothing is at risk, and the recycle simply records how far it
     * got ({@link #recycleResume}) and resumes from the next
     * {@link #table(CharSequence)} or {@link #ensureConnected()} -- see
     * {@link #resumeRecycleIfPending()}. An {@link Error} (OOM/SOE/linkage)
     * passes through untouched, neither recorded nor wrapped -- it is not a
     * recycle verdict.
     * <p>
     * Step 3 mirrors {@code close()}'s deferred-close discipline: when the
     * outgoing engine's close could not confirm SF-worker quiescence it
     * returns with the slot flock retained and {@code isCloseCompleted()}
     * false, releasing both from the worker's exit path. The tail then awaits
     * that deferred release (bounded by
     * {@link #RECYCLE_DEFERRED_CLOSE_MAX_WAIT_MILLIS}) before step 4 rebuilds
     * on the slot -- rebuilding against the retained flock would throw
     * {@code SlotLockContentionException} for what is usually a transient disk
     * stall.
     * <p>
     * Step 7's failure mode is unchanged: by then the swap has committed
     * (step 6), so a failed step-7 setup (dispatcher construction, loop
     * build/start -- environmental, since the socket connect itself is
     * deferred to the I/O thread) leaves a fully coherent sender that is
     * merely disconnected: {@code connected == false}, loop and client already
     * closed and nulled by {@link #ensureConnected()}'s own catch, the fresh
     * engine attached, and the step-6 epoch counter ({@link #symbolDictEpoch})
     * correctly left incremented because the swap really did happen. It
     * rethrows loudly to the triggering caller but the sender stays usable,
     * and the ordinary
     * {@code sendRow() -> ensureConnected()} path retries the deferred setup
     * -- and only that -- on the next send. Nothing can fire a second swap
     * meanwhile: the fresh dictionary is below threshold,
     * {@code manualResetRequested} was consumed at step 6, and
     * {@link #maybeRecycleForDictReset()} requires {@code connected}.
     */
    private void recycleForDictReset() {
        // step 0: own the slot for the whole swap. The parent-anchored logical
        // lock is taken from the live engine's slot directory (null in memory
        // mode: nothing to lock) and held until the rebuilt engine owns the
        // slot's directory flock -- across an abandon too. Nothing is torn
        // down yet, so a failure here never costs the caller a row. A
        // contention (a sibling's startup orphan drainer holding the logical
        // lock for the microseconds between taking it and finding no segment
        // files) leaves the outgoing stack and the arming intact, and the next
        // drained barrier retries. Any other failure is treated as permanent:
        // it usually repeats at every barrier (the slot path has no parent to
        // anchor the lock in, or the parent cannot hold .slot-locks), and
        // step 0 cannot tell that from a transient open failure. Swapping
        // without the lock would let a colliding build() take the slot between
        // the outgoing close and the rebuild, so the sender stops arming
        // instead. Already held when a CLOSE_LOOP abandon re-fires.
        boolean slotLockTakenHere = false;
        if (recycleSlotLock == null) {
            String slotDir = cursorEngine.sfDir();
            if (slotDir != null) {
                try {
                    recycleSlotLock = SlotLock.acquireLogical(slotDir);
                    slotLockTakenHere = true;
                } catch (SlotLockContentionException e) {
                    LOG.debug("symbol dictionary recycle deferred: the slot's logical lock is contended; "
                            + "retried at the next drained row start [epoch={}]", symbolDictEpoch);
                    return;
                } catch (Error e) {
                    throw e;
                } catch (Throwable t) {
                    recycleSlotUnlockable = true;
                    resetArmed = false;
                    LOG.warn("symbol dictionary recycle disabled for this sender: the slot's logical lock "
                            + "could not be taken, so the slot cannot stay owned across the swap. Rows are "
                            + "still accepted and the dictionary keeps growing. The slot directory needs a "
                            + "parent that can hold .slot-locks; if the cause below was transient, a new "
                            + "sender recycles again [slotDir={}]", slotDir, t);
                    return;
                }
            }
        }
        final long lastPublishedFsn = cursorEngine.publishedFsn(); // step 1
        final int dictSizeAtSwap = globalSymbolDictionary.size();
        final long startNanos = System.nanoTime();
        if (lastPublishedFsn >= 0) {
            // Written before teardown: the monitoring accessors keep
            // reporting this durable watermark while cursorEngine is null.
            lastRecycleDurableFsn = fsnEpochBase + lastPublishedFsn;
        }
        // step 2: close the loop - joins the I/O thread, closes the client.
        if (cursorSendLoop != null) {
            final boolean stopped;
            try {
                stopped = closeLoopIfLinkUpInterruptNeutral(cursorSendLoop);
            } catch (Error e) {
                throw e;
            } catch (Throwable t) {
                // close() set the loop's stop flag before throwing, so the loop
                // is irreversibly dying but its I/O thread may still own the
                // engine. Neither proceed with the swap nor claim connectivity;
                // abandon, and let resumeRecycleIfPending() finish the close
                // (a repeated close() converges once the I/O thread exits).
                connected = false;
                recycleResume = RecycleResume.CLOSE_LOOP;
                LOG.warn("symbol dictionary recycle abandoned: closing the outgoing I/O loop "
                        + "failed; the close is finished on the next send [epoch={}]",
                        symbolDictEpoch, t);
                throw rethrowRecycleAbandoned(t, "symbol dictionary recycle abandoned while closing "
                        + "the outgoing I/O loop; retried on the next send");
            }
            if (!stopped) {
                // The I/O thread began a reconnect after the barrier's
                // link check -- typically a server close right behind the
                // ack that drained the ring. Stopping it now could hold
                // this caller for the whole join budget in a credential
                // pull or hostname resolve. Nothing is torn down: give
                // back a lock this call took and stay armed, exactly as
                // the barrier does for a loop it already sees reconnecting.
                if (slotLockTakenHere) {
                    releaseRecycleSlotLock();
                }
                LOG.info("symbol dictionary recycle deferred: the I/O loop began a reconnect; "
                        + "retried at the first drained row start after it [epoch={}]", symbolDictEpoch);
                return;
            }
            if (slotLockTakenHere && cursorSendLoop.getTerminalError() != null) {
                releaseRecycleSlotLock();
            }
            retireStoppedLoop();
        }
        client = null;
        // step 3: fully-drained close of the engine - empties the slot. The
        // parent-anchored logical lock is NOT reclaimed: this sender holds it
        // (step 0) and CursorSendEngine.close(boolean)'s contract says a holder
        // passes false. From here the old engine cannot come back, so record
        // the REBUILD resume point BEFORE anything that can throw.
        CursorSendEngine outgoing = cursorEngine;
        cursorEngine = null;
        connected = false;
        recycleResume = RecycleResume.REBUILD;
        recyclePendingOutgoing = outgoing;
        recyclePendingLastPublishedFsn = lastPublishedFsn;
        try {
            // Detached while the sender is live: a release landing after the
            // commit must not mark the rebuilt engine's flock as released.
            // close() re-attaches it if this engine is still retained then.
            outgoing.setSlotLockReleaseListener(null);
            outgoing.close(recycleSlotLock == null);
        } catch (Error e) {
            throw e;
        } catch (Throwable t) {
            // A throw with the terminal cleanup nevertheless completed (the
            // post-cleanup fsyncDir durability warning) is not a swap
            // failure -- finishClose's finally released the slot regardless.
            // awaitDeferredEngineClose() below tells the two apart: it
            // returns immediately when isCloseCompleted(), parks while the
            // deferred close is in flight, and throws only on a genuinely
            // dead worker.
            LOG.warn("outgoing engine close reported a failure during the symbol dictionary "
                    + "recycle; deferring to the close-completion probe", t);
        }
        completeRecycleRebuild(dictSizeAtSwap, startNanos);
    }

    /**
     * Advances an abandoned recycle. CLOSE_LOOP finishes killing the old
     * loop (no swap -- the old engine and dictionary are intact and the
     * armed recycle re-fires from a later barrier, once the reconnect the
     * next send drives has restored {@code connected}); it re-registers the
     * producer's delta baseline onto the ring as deferred dictionary chunks
     * so the fresh loop's catch-up mirror is rebuilt from the ring, and on a
     * mid-publish failure clamps that baseline to what reached the ring, see
     * below. REBUILD completes the await/rebuild/commit tail; because the
     * commit swaps the dictionary, it refuses while producer state could
     * carry old-dictionary symbol ids (staged rows or a row in progress) --
     * the caller's row fails, rolls back, and the next table() resumes
     * cleanly.
     */
    private void resumeRecycleIfPending() {
        if (recycleResume == RecycleResume.NONE) {
            return;
        }
        if (recycleResume == RecycleResume.CLOSE_LOOP) {
            try {
                closeLoopInterruptNeutral(cursorSendLoop); // re-signals; converges once the I/O thread exits
            } catch (Error e) {
                throw e;
            } catch (Throwable t) {
                throw rethrowRecycleAbandoned(t, "the outgoing I/O loop is still stopping; "
                        + "retried on the next send");
            }
            retireStoppedLoop();
            client = null;
            // The dead loop took its catch-up mirror with it, but the ring can
            // carry what the mirror had: re-register [0..sentMaxSymbolId] as
            // deferred dictionary chunks plus the commit that closes their
            // group -- the same shape the chunk fallback ships. The fresh loop
            // ensureConnected() builds next replays them in order ahead of any
            // data frame, so the server's dictionary is rebuilt before a row
            // can reference an old id, and the baseline survives instead of
            // degrading every later flush to a full re-registration (which a
            // dictionary over the server batch cap can never ship at all).
            // recycleResume is cleared BEFORE the publish: a throw below must
            // degrade (the watermark tracks the ringed coverage), never leave this arm
            // reachable with a null loop.
            recycleResume = RecycleResume.NONE;
            recoveredTailMirrorMaxSymbolId = -1;
            // Snapshot the volatile cap ONCE, as flushPendingRows and sendRow do:
            // serverMaxBatchSize can drop mid-stream via applyServerBatchSizeLimit,
            // and re-reading it between the guard and the publish call could size
            // the chunks against a cap that changed underneath them.
            int cap = serverMaxBatchSize;
            if (deltaDictEnabled && cap > 0 && sentMaxSymbolId >= 0) {
                Runnable commitFault = resumeCommitFaultForTesting;
                try {
                    publishDictionaryChunks(cap, 0, sentMaxSymbolId);
                    if (commitFault != null) {
                        commitFault.run();
                    }
                    sendCommitMessage();
                    // sentMaxSymbolId is KEPT: the ring now carries what the
                    // dead loop's mirror had.
                } catch (Error e) {
                    // The watermark is already right whichever half threw:
                    // publishDictionaryChunks clamped it to the chunks that
                    // reached the ring before rethrowing, and an Error from the
                    // commitFault seam or from sendCommitMessage() lands here
                    // AFTER the publish returned with full coverage, so the
                    // watermark == the ring's coverage == what the fresh loop's
                    // mirror will hold. The only debt left is the chunks' open
                    // deferred group when sendCommitMessage itself failed: close
                    // it best-effort (commitOrphanedDictionaryChunks never
                    // throws), exactly as the Throwable arm does; the next data
                    // frame closes it too if this attempt fails. The Error
                    // itself is never swallowed.
                    if (hasDeferredMessages) {
                        commitOrphanedDictionaryChunks(e);
                    }
                    throw e;
                } catch (Throwable t) {
                    // Cap rejection, seal/buffer-recycle timeout, or
                    // appendBlocking's backpressure deadline (no drainer is
                    // attached here, so a full ring parks until the deadline):
                    // publishDictionaryChunks already clamped the watermark to
                    // the ringed coverage (-1 when nothing reached the ring, so
                    // the next flush re-registers from 0). A failure of
                    // sendCommitMessage itself lands here with full coverage
                    // ringed and the watermark kept; it is NOT covered by
                    // publishDictionaryChunks' internal orphan handling (that
                    // fires only when a chunk publish throws), so close the
                    // deferred group's commit debt here -- an open group would
                    // clamp ackedFsn for the connection's whole life.
                    if (hasDeferredMessages) {
                        commitOrphanedDictionaryChunks(t);
                    }
                    LOG.warn("symbol dictionary re-registration after an abandoned recycle "
                            + "failed; the delta baseline now covers the chunks that reached "
                            + "the ring [epoch={}, sentMaxSymbolId={}]",
                            symbolDictEpoch, sentMaxSymbolId, t);
                }
            } else {
                // Full-dict mode has no cross-batch dictionary state to
                // preserve, and an unknown server cap cannot size chunks:
                // drop the baseline; the next flush re-registers from 0.
                sentMaxSymbolId = -1;
            }
            return;
        }
        // REBUILD
        if (pendingRowCount != 0
                || (currentTableBuffer != null && currentTableBuffer.hasInProgressRow())) {
            throw new LineSenderException(
                    "a symbol dictionary recycle is completing; finish or cancel the "
                            + "in-progress row and retry");
        }
        completeRecycleRebuild(globalSymbolDictionary.size(), System.nanoTime());
    }

    /**
     * Always throws; the declared return type exists purely so every caller
     * can write {@code throw rethrowRecycleAbandoned(...)} and make an
     * accidental fall-through past an abandoned recycle unrepresentable.
     */
    private RuntimeException rethrowRecycleAbandoned(Throwable t, String message) {
        if (t instanceof Error) {
            throw (Error) t;
        }
        if (t instanceof LineSenderException) {
            throw (LineSenderException) t;
        }
        throw new LineSenderException(t).put(message);
    }

    /**
     * Drops the outgoing loop once its close() has returned and carries its
     * ever-connected sticky over: close joins the I/O thread, so a connect
     * that landed mid-window is final here, and this is the only place an
     * ASYNC-initial sender's connect (observed only by the I/O thread)
     * reaches {@code hasLoopEverConnected}. It carries the schema state over
     * the same way; see {@code hasLoopNegotiatedSchema}. A loop that latched a terminal
     * error while it was stopping is kept instead and its error thrown, so
     * {@link #checkConnectionError()} throws it from every later call, as on
     * a sender that never recycled.
     */
    private void retireStoppedLoop() {
        cursorSendLoop.checkError();
        healthTracker.connectionLost();
        hasLoopEverConnected |= cursorSendLoop.hasEverConnected();
        recycledSchemaCache.clear();
        cursorSendLoop.exportSchemaCache(recycledSchemaCache);
        cursorSendLoop = null;
    }

    /**
     * Sends an empty QWP message without FLAG_DEFER_COMMIT to trigger
     * the server-side commit of all previously deferred rows.
     */
    private void sendCommitMessage() {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Sending commit message for deferred batch");
        }
        encoder.setDeferCommit(false);
        // A commit carries no rows, and it must also carry NO symbols. Passing the
        // baseline as BOTH bounds makes the delta empty by construction in either
        // mode -- [baseline+1 .. baseline] -- which is the only shape that is
        // unconditionally correct here:
        //
        //  - Delta mode: sendCommitMessage does NOT write-ahead-persist the
        //    dictionary, so shipping a symbol would put an id on the wire that a
        //    recovered slot cannot rebuild from the persisted .symbol-dict,
        //    diverging the producer dictionary from the surviving frames and
        //    silently misattributing reused ids after a crash.
        //  - Full-dict mode: the baseline is -1, so the frame carries deltaStart 0
        //    with a zero count -- always accepted, and it needs to register
        //    nothing because the group's data frames already did. Deriving the
        //    bound from currentBatchMaxSymbolId instead USED to be safe only
        //    because "the prior flush reset it to -1", which is not guaranteed:
        //    flushPendingRows returns early without resetting it when
        //    pendingRowCount is 0 or every table is empty, and cancelRow leaves a
        //    registered symbol's id behind. A commit reached through that window
        //    re-shipped the ENTIRE dictionary from id 0 in a frame no cap check
        //    or chunker covers -- the exact oversized-frame wall the chunking
        //    above exists to remove, on the one path that bypassed it.
        //
        // Any symbol a cancelled row leaked is picked up (and, in delta mode,
        // persisted) by the next real flush, whose persistNewSymbolsBeforePublish
        // resumes from pd.size().
        if (!ensureRecoveredOrphanTailBarrier()) {
            return;
        }
        int commitBaseline = symbolDeltaBaseline();
        encoder.beginMessage(0, globalSymbolDictionary, commitBaseline, commitBaseline);
        int messageSize = encoder.finishMessage();
        QwpBufferWriter buffer = encoder.getBuffer();
        ensureActiveBufferReady();
        activeBuffer.ensureCapacity(messageSize);
        activeBuffer.write(buffer.getBufferPtr(), messageSize);
        activeBuffer.incrementRowCount();
        sealAndSwapBuffer();
        lastCommitBoundaryFsn = cursorEngine.publishedFsn();
        clearTransactionState();
    }

    private SenderErrorHandler userErrorHandler() {
        SenderErrorHandler h = errorHandler;
        return h == DefaultSenderErrorHandler.INSTANCE ? null : h;
    }

    /**
     * Advances the delta baseline once a frame carrying the current batch's
     * symbols has been queued onto the ring. No-op in full-dict mode. Only ever
     * moves the baseline forward, so a batch that used no new symbols leaves it
     * unchanged.
     */
    private void advanceSentMaxSymbolId() {
        if (deltaDictEnabled && currentBatchMaxSymbolId > sentMaxSymbolId) {
            sentMaxSymbolId = currentBatchMaxSymbolId;
        }
    }

    /**
     * Stops emitting delta dictionaries for the rest of this epoch, after the
     * per-slot {@code .symbol-dict} has proved unwritable -- a symbol-dictionary
     * recycle re-derives {@code deltaDictEnabled} from the fresh engine (the
     * healing contract; see {@link #recycleForDictReset()}).
     * <p>
     * The side-file can stop accepting appends mid-run -- a full disk or an exhausted
     * quota, where SF's own segments stay writable because they are pre-allocated mmap
     * files while the dictionary is the one thing still growing. Without a way back,
     * {@code deltaDictEnabled} is written once at {@code setCursorEngine} and every
     * later {@code flush()} re-throws forever: a condition store-and-forward is built
     * to survive becomes total, permanent ingestion loss.
     * <p>
     * Full self-sufficient frames need no side file at all -- each carries the whole
     * dictionary from id 0, which is exactly what recovery and orphan-drain replay
     * against a fresh server. So degrade instead of dying. The producer's monotonic
     * baseline stops being consulted ({@link #symbolDeltaBaseline()} returns -1), and
     * the write-ahead persist becomes a no-op.
     * <p>
     * Producer-thread only, like every other reader of {@code deltaDictEnabled}.
     */
    private void disableDeltaDict(Throwable cause) {
        if (!deltaDictEnabled) {
            return;
        }
        deltaDictEnabled = false;
        LOG.warn("symbol dictionary persistence failed; this sender has switched to full "
                + "self-sufficient frames for the rest of this epoch (bandwidth cost only -- "
                + "no data is at risk, and recovery replays such frames without a side file; "
                + "a symbol dictionary recycle re-derives delta mode from the fresh engine)",
                cause);
    }

    /**
     * On-wire byte cost of one symbol-dictionary entry, exactly as
     * {@code NativeBufferWriter.putString} writes it: {@code [varint utf8Len][utf8]}.
     * Both of that method's branches (the ASCII fast path, which reserves
     * {@code varintSize(charLen) == varintSize(utf8Len)}, and the two-pass fallback)
     * produce this size, so the chunker below sizes frames against the same
     * arithmetic the encoder will use rather than an independent estimate.
     */
    private int dictionaryEntryWireBytes(int id) {
        int utf8Len = NativeBufferWriter.utf8Length(globalSymbolDictionary.getSymbol(id));
        return NativeBufferWriter.varintSize(utf8Len) + utf8Len;
    }

    /**
     * Whether the {@code Authorization} header is re-derived on every handshake from a caller-supplied
     * token provider, rather than being a constant captured once. A rotating credential makes a
     * {@code 401} potentially recoverable, which the orphan drainer's terminal policy depends on; see
     * {@link #fixedAuthHeader(String)}.
     */
    private boolean hasDynamicCredential() {
        return authorizationHeaderSupplier != null && !(authorizationHeaderSupplier instanceof FixedAuthHeader);
    }

    /**
     * Writes the ids the surviving frames contributed above the persisted prefix back
     * into {@code .symbol-dict}, immediately, before any new frame can be published.
     * <p>
     * {@link #seedGlobalDictionaryFromPersisted} can rebuild the producer dictionary from
     * TWO sources -- the side-file's intact prefix and the surviving frames' own delta
     * sections -- and then resumes {@code sentMaxSymbolId} at the combined tip. When the
     * frames contributed anything, that tip is ABOVE {@code pd.size()}, so every frame
     * published from here on carries a {@code deltaStart} the side-file cannot describe.
     * That breaks the write-ahead invariant the whole design rests on: the persisted
     * dictionary must be a superset of every recoverable frame's references.
     * <p>
     * The steady-state write-ahead does NOT close that gap on its own. It persists
     * {@code [pd.size() .. currentBatchMaxSymbolId]} and returns early when the batch's
     * highest id is below {@code pd.size()}, so it heals only if -- and only as far as --
     * a later batch happens to reference the recovered high ids. Meanwhile the frames
     * that carry those ids are the oldest unacked, so they are the FIRST to be acked and
     * trimmed. Once they are gone, an ordinary process crash (which store-and-forward
     * promises to survive; only the original tear needs a host crash) leaves a slot whose
     * frames reference ids nothing holds: recovery marks a gap and {@code build()}
     * quarantines it with "resend the affected data".
     * <p>
     * Healing here, eagerly and in full, restores the invariant before the window opens.
     */
    private void healPersistedDictionary(PersistedSymbolDict pd) {
        if (pd == null || !deltaDictEnabled) {
            return;
        }
        int from = pd.size();
        int to = globalSymbolDictionary.size() - 1;
        if (to < from) {
            return; // the side-file already covers everything the frames defined
        }
        try {
            pd.appendSymbols(globalSymbolDictionary, from, to);
        } catch (Throwable t) {
            // A recognised mmap access fault is NOT a JVM failure to propagate: it is how
            // an unbacked or sparse append page surfaces, and commitMappedChunk uses
            // Crc32c.updateUnsafe precisely so it arrives catchable here. Rethrowing it
            // raw skips disableDeltaDict, and from healPersistedDictionary it escapes
            // Sender.build() as neither UnreplayableSlotException nor LineSenderException,
            // so the slot is neither quarantined nor reported and every restart re-faults
            // the same page.
            if (t instanceof Error && !MmapSegment.isMmapAccessFault(t)) {
                throw (Error) t;
            }
            // Do NOT fail recovery: the surviving frames still carry these ids in their
            // own deltas, so THIS session replays correctly either way. Only a future
            // recovery, after those frames are trimmed, would be affected -- and the
            // degrade below removes even that exposure by dropping back to frames that
            // need no side file.
            disableDeltaDict(t);
        }
    }

    /**
     * Appends the symbols this frame introduces ({@code [sentMaxSymbolId+1 ..
     * currentBatchMaxSymbolId]}) to the slot's persisted dictionary BEFORE the
     * frame is published to the ring. This write-ahead ordering keeps the
     * persisted dictionary a superset of every process-crash-recoverable frame's
     * references, so recovery and orphan-drain can re-register it on a fresh
     * server. Not fsync'd (see PersistedSymbolDict) -- a host crash that tears it
     * is caught by the send loop's replay guard. No-op in memory mode (no
     * persisted dictionary) and when the frame introduces no new symbols.
     */
    private void persistNewSymbolsBeforePublish() {
        if (!deltaDictEnabled || cursorEngine == null) {
            return;
        }
        PersistedSymbolDict pd = cursorEngine.getPersistedSymbolDict();
        if (pd == null) {
            return;
        }
        // Persist [pd.size() .. currentBatchMaxSymbolId] as ONE write, BEFORE the
        // frame is published.
        //
        // Resume from the dictionary's own durable size, NOT sentMaxSymbolId+1:
        // the persist advances pd.size() only after a full write, whereas
        // sentMaxSymbolId only advances after the WHOLE frame is published (via
        // advanceSentMaxSymbolId, after activeBuffer.write). If a prior persist
        // threw (short write -- disk full/quota) or the publish threw, the frame
        // was not published and sentMaxSymbolId stayed put, while the symbols
        // before the failure are already on disk. Keying the resume point off
        // sentMaxSymbolId+1 would re-append that persisted prefix on the retry,
        // duplicating entries and corrupting the dense id->symbol mapping recovery
        // relies on (position i must be symbol id i). pd.size() resumes exactly
        // past what is already durable, so the write-ahead is idempotent.
        int from = pd.size();
        if (currentBatchMaxSymbolId < from) {
            return; // nothing new to persist (warm batch, or an idempotent retry)
        }
        // Fast path: the frame the encoder just built already holds these symbols
        // in its delta section as [len][utf8]... -- byte-identical to what
        // PersistedSymbolDict stores. In the common case pd.size() equals the
        // frame's delta start id (sentMaxSymbolId+1), so persist those bytes
        // straight from the frame instead of re-encoding the symbols. After a
        // failed publish the durable size has run ahead of the wire baseline, so
        // the frame's delta covers MORE than remains to persist; then re-encode
        // just the [from .. currentBatchMaxSymbolId] suffix.
        try {
            if (from == sentMaxSymbolId + 1) {
                QwpBufferWriter buffer = encoder.getBuffer();
                pd.appendRawEntries(
                        buffer.getBufferPtr() + encoder.getDeltaEntriesStart(),
                        encoder.getDeltaEntriesLen(),
                        currentBatchMaxSymbolId - from + 1);
            } else {
                pd.appendSymbols(globalSymbolDictionary, from, currentBatchMaxSymbolId);
            }
        } catch (Throwable t) {
            // A failed write to the persisted dictionary throws a low-level
            // IllegalStateException: in production that is ff.allocate refusing to grow
            // the mmap append window (how a full disk / exhausted quota surfaces there),
            // and behind an injected facade a short positioned write. Surface it as a
            // LineSenderException -- like every other flush-path failure, e.g. the cursor
            // append in sealAndSwapBuffer -- so a caller catching LineSenderException
            // around flush() also catches a disk-full during the write-ahead persist. The
            // persist ran before publish and pd.size() did not advance on the failure, so
            // the still-buffered rows re-persist the same range idempotently on retry.
            // A JVM Error is never a persist failure; let it propagate -- except a
            // recognised mmap access fault, which is NOT a JVM failure to propagate: it
            // is how an unbacked or sparse append page surfaces, and commitMappedChunk
            // uses Crc32c.updateUnsafe precisely so it arrives catchable here. Rethrowing
            // it raw skips disableDeltaDict, and from healPersistedDictionary it escapes
            // Sender.build() as neither UnreplayableSlotException nor LineSenderException,
            // so the slot is neither quarantined nor reported and every restart re-faults
            // the same page.
            if (t instanceof Error && !MmapSegment.isMmapAccessFault(t)) {
                throw (Error) t;
            }
            // Degrade before throwing, so this failure is survivable rather than terminal:
            // every LATER flush emits full self-sufficient frames, which need no side file
            // (see disableDeltaDict). This one flush still has to fail -- beginMessage has
            // already baked a delta deltaStart into the staged frame, and publishing it
            // would put ids on the ring that the side-file cannot describe. The throw
            // precedes every publish, so the caller's rows stay buffered and the next
            // flush() re-encodes them from id 0.
            disableDeltaDict(t);
            throw new LineSenderException("failed to persist symbol dictionary before publish; "
                    + "this sender has switched to full self-sufficient frames -- retry the flush", t);
        }
    }

    /**
     * Publishes symbol ids {@code [from, batchMaxId]} as DEFERRED, table-less
     * frames, each chunked under {@code cap}, so the batch's data frames can then
     * encode against an empty delta.
     * <p>
     * <b>Why this exists.</b> A full-dictionary frame carries the whole dictionary from
     * id 0, so its fixed overhead grows with lifetime symbol cardinality. Once that
     * overhead reaches the server's batch cap -- alone, or beside a table body --
     * EVERY frame is oversized however the batch is split,
     * {@code flushPendingRowsSplit}'s pre-flight rejects it, and the sender can never
     * flush again: {@code reset()} discards rows, not the dictionary, so the next
     * batch fails identically. Chunking the dictionary into its own frames removes
     * the wall -- each chunk carries a contiguous id range sized under the cap,
     * exactly as {@code CursorWebSocketSendLoop.sendDictCatchUp} chunks the reconnect
     * catch-up.
     * <p>
     * <b>Why it is safe to make the data frames non-self-sufficient.</b> Full-dict mode
     * exists so a recovered or orphan-drained slot never replays a frame whose symbol
     * ids nothing registered. The chunks preserve that, one level up: they are emitted
     * with {@code FLAG_DEFER_COMMIT}, and the server refuses to advance its cumulative
     * ack watermark over uncommitted deferred rows (it marks them and, as a last
     * resort, clamps the watermark and logs {@code critical}). A deferred group is
     * therefore atomic with respect to the client's trim watermark: the chunks cannot
     * be trimmed away ahead of the data frames that depend on them, so the GROUP is
     * self-sufficient even though its individual frames are not. Recovery replays it
     * whole, in order, and {@code RecoveredFrameAnalysis} folds the chunks' deltas
     * before it reaches the data frames.
     * <p>
     * For the full-dict caller the baseline is deliberately NOT persisted into
     * {@code sentMaxSymbolId}: full-dict mode carries no cross-batch dictionary
     * state, so every batch re-registers. The delta-mode caller (the CLOSE_LOOP
     * resume) keeps its baseline itself when the publish completes -- these
     * chunks re-register exactly the ids that baseline already covers -- and
     * when it does not, the catch below clamps that baseline to the chunks
     * that reached the ring before closing their group, so the watermark always
     * equals the ringed coverage.
     * <p>
     * Nothing reaches the ring for an unshippable batch: every entry is validated
     * against the cap BEFORE any chunk is published, so a symbol too large to ship
     * at all throws with nothing on the ring; and neither caller publishes a chunk
     * for a batch that will be rejected: the full-dict fallback caller
     * ({@code flushPendingRows}) has already proven the batch's bodies fit an empty
     * delta before calling here, and the delta-mode resume caller
     * ({@code resumeRecycleIfPending}) ships no data frames in the group at all. A
     * failure mid-publish leaves a prefix of the chunks ringed with their group
     * closed by the orphan commit.
     */
    private void publishDictionaryChunks(int cap, int from, int batchMaxId) {
        // Delta-mode callers (the CLOSE_LOOP resume re-registration) may only
        // ship ids the write-ahead persist already made durable -- guaranteed
        // by persistNewSymbolsBeforePublish's ordering. The full-dict fallback
        // caller and the degraded delta->full state (a persist failure flipped
        // deltaDictEnabled off while pd froze) ship self-sufficient chunk
        // groups and carry no such contract.
        assert !deltaDictEnabled || isChunkRangeDurable(batchMaxId);
        // chunkStart is the first id of the chunk in flight: every id below it
        // is on the ring, nothing at or above it is. Declared outside the try
        // so the catch can size the coverage that actually landed.
        int chunkStart = from;
        long chunkBytes = 0;
        boolean anyChunkPublished = false;
        try {
            // Pass one: prove every entry is shippable on its own, before anything
            // reaches the ring. A symbol wider than the cap cannot be split across
            // frames, so it can never be registered and the batch is unshippable --
            // say that plainly rather than let it surface as an unexplained oversized
            // frame from the chunk loop below.
            for (int id = from; id <= batchMaxId; id++) {
                long soloFrameBytes = (long) QwpConstants.HEADER_SIZE
                        + NativeBufferWriter.varintSize(id)
                        + NativeBufferWriter.varintSize(1)
                        + dictionaryEntryWireBytes(id);
                if (soloFrameBytes > cap) {
                    throw new BatchTooLargeForCapException("a single symbol value is too large for the server batch cap")
                            .put(" [symbolId=").put(id)
                            .put(", frameBytes=").put(soloFrameBytes)
                            .put(", serverMaxBatchSize=").put(cap).put(']')
                            .put("; a symbol value cannot be split across frames -- shorten it, "
                                    + "raise the server's maximum batch size, or use a varchar "
                                    + "column instead of symbol for this data");
                }
            }
            if (!ensureRecoveredOrphanTailBarrier()) {
                return;
            }
            // Pass two publishes. Every chunk is a DEFERRED frame, so from the first
            // successful publish onward this method owns a commit debt: if a later chunk
            // throws (sealAndSwapBuffer's buffer-recycle timeout, or appendBlocking's
            // backpressure deadline when the ring is at sf_max_total_bytes), nothing
            // downstream closes the group of the chunks already on the ring. Close it in
            // the catch instead -- see commitOrphanedDictionaryChunks -- outside
            // transactional mode: there the chunks belong to the caller's open
            // transaction, which the caller commits or rolls back.
            for (int id = from; id <= batchMaxId; id++) {
                int entryBytes = dictionaryEntryWireBytes(id);
                // Size the frame this entry WOULD produce, with the count varint the
                // grown chunk actually needs -- a reserve-based estimate can be one byte
                // short exactly when the count crosses a varint boundary.
                long withEntry = (long) QwpConstants.HEADER_SIZE
                        + NativeBufferWriter.varintSize(chunkStart)
                        + NativeBufferWriter.varintSize(id - chunkStart + 1)
                        + chunkBytes + entryBytes;
                if (id > chunkStart && withEntry > cap) {
                    publishDictionaryChunk(chunkStart, id - 1);
                    anyChunkPublished = true;
                    chunkStart = id;
                    chunkBytes = 0;
                }
                chunkBytes += entryBytes;
            }
            publishDictionaryChunk(chunkStart, batchMaxId);
        } catch (Throwable t) {
            if (deltaDictEnabled) {
                // The delta-mode caller (the CLOSE_LOOP resume) re-registers
                // [0..sentMaxSymbolId] from a watermark the ring may now cover
                // only partially. Clamp it to the coverage that landed so the
                // orphan commit below, reclaimUnsentSymbolIds' floor and every
                // later delta anchor at what the fresh loop's mirror will hold:
                // above it the replay guard fails the loop with a false "host
                // crash", below it a ringed id could be reclaimed and rebound.
                // publishDictionaryChunk cannot throw with its frame already
                // appended (sealAndSwapBuffer's throw sites precede the append),
                // so chunkStart - 1 is exact; a pre-flight rejection leaves it
                // at from - 1 (nothing ringed, the mirror is gone, the next
                // flush re-registers from 0). Full-dict mode never reads the
                // watermark as a baseline and never reclaims -- leave it alone.
                sentMaxSymbolId = Math.min(sentMaxSymbolId, chunkStart - 1);
            }
            if (anyChunkPublished && !transactional) {
                commitOrphanedDictionaryChunks(t);
            }
            throw t;
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("Registered symbol dictionary in chunks [from={}, to={}, cap={}]",
                    from, batchMaxId, cap);
        }
    }

    private boolean isChunkRangeDurable(int batchMaxId) {
        if (cursorEngine == null) {
            return true;
        }
        PersistedSymbolDict pd = cursorEngine.getPersistedSymbolDict();
        return pd == null || pd.size() > batchMaxId;
    }

    /**
     * Publishes one deferred, table-less frame registering symbol ids
     * {@code [startId, endId]}. Mirrors {@link #sendCommitMessage()}'s publish
     * sequence; the caller restores the encoder's defer flag before encoding the
     * batch's data frames.
     */
    private void publishDictionaryChunk(int startId, int endId) {
        Runnable chunkFault = chunkPublishFaultForTesting;
        if (chunkFault != null) {
            chunkFault.run();
        }
        encoder.setDeferCommit(true);
        // confirmedMaxId = startId - 1 makes beginMessage emit deltaStart = startId,
        // deltaCount = endId - startId + 1.
        encoder.beginMessage(0, globalSymbolDictionary, startId - 1, endId);
        int messageSize = encoder.finishMessage();
        QwpBufferWriter buffer = encoder.getBuffer();
        ensureActiveBufferReady();
        activeBuffer.ensureCapacity(messageSize);
        activeBuffer.write(buffer.getBufferPtr(), messageSize);
        activeBuffer.incrementRowCount();
        // The chunk reaches the ring carrying FLAG_DEFER_COMMIT, so the server withholds
        // its ack and clamps the connection's cumulative-ack watermark until the group
        // commits. sealAndSwapBuffer() records the open group, so when the batch meant
        // to close it throws instead, close() and the next flush still commit it, and
        // ackedFsn does not freeze for the connection's whole life.
        sealAndSwapBuffer();
    }

    /**
     * Returns the ids a discarded batch registered but never shipped, so a later
     * batch does not have to re-encode them.
     * <p>
     * Delta mode anchors every section at {@code sentMaxSymbolId + 1}, and that
     * watermark only advances when a frame is published. Symbols an abandoned
     * batch registered therefore sit permanently between the watermark and the
     * dictionary tip: the next batch that touches ANY newer id spans them again,
     * so the section never shrinks and the sender stays wedged on the very cap
     * rejection {@code reset()} is documented to clear. Whether it recovers
     * depended entirely on whether the caller's next row happened to reuse an old
     * symbol -- which is not a contract.
     * <p>
     * <b>The floor is what makes reuse safe.</b> An id may be reclaimed only while
     * nothing has bound it to a string yet:
     * <ul>
     *   <li>{@code id <= sentMaxSymbolId} is in a frame on the ring and in the
     *       send loop's catch-up mirror;</li>
     *   <li>{@code id < pd.size()} is in the {@code .symbol-dict} that recovery
     *       replays positionally -- the write-ahead persist runs BEFORE the
     *       publish, so a persist that succeeded under a publish that failed
     *       leaves durable ids above the watermark.</li>
     * </ul>
     * Handing either to a different string is the silent misattribution the dense
     * id space exists to prevent, so the floor is the max of the two.
     * <p>
     * Full-dict mode is excluded. Its sections always start at id 0, so there is
     * no lifetime anchor to shrink and nothing to gain -- while reclaiming would
     * let a later frame define a different string at an id a frame already on the
     * ring defines, which is precisely the hazard above.
     */
    private void reclaimUnsentSymbolIds() {
        if (!deltaDictEnabled) {
            return;
        }
        int floor = sentMaxSymbolId + 1;
        PersistedSymbolDict pd = cursorEngine == null ? null : cursorEngine.getPersistedSymbolDict();
        if (pd != null) {
            int durable = pd.size();
            if (durable > floor) {
                floor = durable;
            }
        }
        globalSymbolDictionary.truncateTo(floor);
    }

    private void resetSymbolDictStateForNewConnection() {
        // Runs on the foreground connect only -- NOT on the I/O thread's
        // reconnect/failover path. sentMaxSymbolId is deliberately left
        // untouched: in delta mode the I/O thread re-registers the whole
        // dictionary with a catch-up frame on reconnect, so the producer's
        // monotonic baseline must survive the wire boundary; resetting it would
        // desync the producer from the I/O thread's sent-dictionary count.
        //
        // currentBatchMaxSymbolId is batch-scoped, not connection-scoped: a
        // flush ships exactly [sentMaxSymbolId+1 .. currentBatchMaxSymbolId],
        // so clearing it while a batch already references those ids ships a
        // delta that OMITS them and puts rows on the wire pointing at symbol
        // ids the server never received. Clearing it used to be unconditional
        // and harmless because build() connects before the application can
        // register anything. That no longer holds: a symbol-dictionary recycle
        // whose step-7 connect failed defers the connect to the next
        // sendRow(), which runs after symbol() has registered the ids of the
        // row being built. Reset only from the drained state the old code
        // assumed.
        if (pendingRowCount == 0
                && (currentTableBuffer == null || !currentTableBuffer.hasInProgressRow())) {
            currentBatchMaxSymbolId = -1;
        }
    }

    /**
     * On recovery, repopulates the producer's {@link GlobalSymbolDictionary} so that newly
     * ingested symbols continue ABOVE every id the surviving frames already define, and
     * resumes the delta baseline at that tip.
     * <p>
     * Seeds from TWO sources, in this order:
     * <ol>
     *   <li>the slot's persisted {@code .symbol-dict} -- its intact prefix; then</li>
     *   <li>the surviving frames' OWN delta sections, for every id above that prefix
     *       ({@link CursorSendEngine#addRecoveredSymbolsTo}).</li>
     * </ol>
     * Those are exactly the two sources, in exactly the order, that the send loop's mirror
     * is built from: its constructor seeds {@code sentDictCount} from the same dictionary,
     * and {@code accumulateSentDict} then extends it from the same frames as they replay. So
     * the producer's {@code sentMaxSymbolId + 1} and the loop's {@code sentDictCount} land on
     * the same number BY CONSTRUCTION -- the invariant the torn-dictionary guard rests on --
     * rather than by the two happening to agree.
     * <p>
     * Uses {@link GlobalSymbolDictionary#addRecoveredSymbol} (append, NOT de-dup): the
     * persisted dictionary, the on-wire delta and the mirror all key on the entry POSITION
     * (id), so the producer's id space must match the recovered entry count exactly.
     * {@code getOrAddSymbol} would collapse two source strings that decode to the same
     * characters -- only malformed lone UTF-16 surrogates, which UTF-8-encode to {@code '?'}
     * -- leaving this dictionary SHORTER than the count and silently misattributing later
     * symbols.
     * <p>
     * <b>Why seeding from the frames matters.</b> The dictionary is not fsync'd (see
     * {@code PersistedSymbolDict}), so a host/power crash can tear off its newest entries
     * while the segment frames that introduced those ids survive -- and those newest frames,
     * being the least likely to be acked, are exactly the ones that replay. Seeded from the
     * short dictionary alone, this producer would hand its next new symbol an id those frames
     * already define, putting two symbols on one id and silently misattributing values. The
     * old code detected that and threw, which was safe but far too blunt: it bricked
     * {@code build()} for slots the background drainer replays PERFECTLY, because the frames
     * carry the torn-off symbols in their own deltas and {@code accumulateSentDict} rebuilds
     * the dictionary from them. This method now rebuilds the producer from the same bytes,
     * so a torn -- or entirely lost -- dictionary is recoverable whenever the surviving
     * frames define the ids themselves. The next flush's write-ahead persist then re-writes
     * those ids (it resumes from {@code pd.size()}), healing the side-file on disk.
     * <p>
     * <b>What still fails clean.</b> A genuine GAP: the ids below a surviving frame's delta
     * start were introduced by frames that were acked and TRIMMED away, so they lived only in
     * the lost dictionary and nothing can rebuild them.
     * {@code addRecoveredSymbolsTo} returns -1 for that and we throw. It is the same
     * condition the send loop's replay guard ({@code deltaStart > sentDictCount}) trips on, so
     * producer and drainer now agree on exactly which slots are recoverable, instead of the
     * producer rejecting slots the drainer drains.
     */
    private void seedGlobalDictionaryFromPersisted(PersistedSymbolDict pd) {
        if (cursorEngine == null) {
            return;
        }
        // 1. The dictionary's intact prefix. addRecoveredSymbol appends without de-dup, so
        //    the producer's size tracks pd.size() exactly -- which is what the send loop's
        //    mirror also seeds sentDictCount from.
        // Pre-size before pouring the recovered symbols in. The default capacity is 64,
        // so rebuilding a large dictionary rehashed the map ~log2(n/64) times, each pass
        // O(current size) -- roughly doubling the rebuild and touching a growing table
        // the whole way. recoveredMaxSymbolId + 1 is the upper bound the seed can reach.
        long expected = Math.max(pd == null ? 0L : pd.recoveredSize(),
                cursorEngine.recoveredMaxSymbolId() + 1L);
        if (cursorEngine.hasRecoveredTailSymbols()) {
            expected = Math.max(expected, cursorEngine.recoveredTailCoverage());
        }
        expected = Math.min(expected, QwpConstants.MAX_SYMBOL_DICTIONARY_SIZE);
        if (expected > globalSymbolDictionary.size()) {
            globalSymbolDictionary = new GlobalSymbolDictionary((int) expected);
        }
        int baseline = 0;
        if (pd != null && pd.size() > 0) {
            pd.addLoadedSymbolsTo(globalSymbolDictionary);
            baseline = globalSymbolDictionary.size();
        }
        // 2. Everything the surviving frames define above that prefix, straight out of their
        //    own delta sections -- the same bytes, in the same order, accumulateSentDict will
        //    feed the mirror as those frames go back on the wire.
        long coverage = cursorEngine.addRecoveredSymbolsTo(baseline, globalSymbolDictionary);
        if (coverage < 0) {
            // A gap: the surviving frames reference ids below their own delta start,
            // introduced by frames since acked and trimmed away, and the persisted
            // dictionary no longer holds them (a host crash tore its unsynced tail, or it
            // could not be opened). That gap only matters for frames that will REPLAY.
            // When every recovered committed frame is already acked
            // (ackedFsn >= recoveredCommitBoundaryFsn), NOTHING replays: the gap is in
            // data the server already has, and the retired orphan-deferred tail above the
            // commit boundary is never transmitted. Throwing here would raise a false
            // "resend required" for delivered data AND -- because such a slot is fully
            // drained -- let build()'s connect-path close unlink the (already-delivered)
            // bytes the quarantine claims to preserve. So DON'T throw: seed the intact
            // prefix only; addRecoveredSymbolsTo adds nothing on a -1 exactly as the
            // send loop's mirror does, so the producer baseline and the mirror's
            // sentDictCount still agree by construction. The producer resumes above the
            // prefix and the fully-drained slot is cleaned up on close.
            long ackedFsn = cursorEngine.ackedFsn();
            long commitBoundaryFsn = cursorEngine.recoveredCommitBoundaryFsn();
            if (ackedFsn >= commitBoundaryFsn) {
                if (cursorEngine.hasRecoveredTailSymbols()) {
                    // Every committed frame is already acked, and a self-sufficient
                    // deferred tail repaired the gap: reserve those tail IDs so new
                    // commits appended ahead of tail retirement never collide with
                    // them on a later crash recovery.
                    int preTailSize = globalSymbolDictionary.size();
                    cursorEngine.addRecoveredTailSymbolsTo(globalSymbolDictionary);
                    if (globalSymbolDictionary.size() > preTailSize) {
                        recoveredTailMirrorMaxSymbolId = globalSymbolDictionary.size() - 1;
                    }
                }
                sentMaxSymbolId = globalSymbolDictionary.size() - 1;
                healPersistedDictionary(pd);
                LOG.info("recovered store-and-forward slot has a torn/incomplete symbol dictionary, "
                                + "but every committed frame was already acked so nothing needs replaying; "
                                + "resuming on the intact prefix without quarantine and without data loss "
                                + "[recoveredPrefixSize={}, seededSize={}, ackedFsn={}, commitBoundaryFsn={}]",
                        baseline, globalSymbolDictionary.size(), ackedFsn, commitBoundaryFsn);
                return;
            }
            // Genuine loss: unacked committed frames reference ids nothing still holds.
            // Typed, because Sender.build() sets such a slot aside instead of failing: this
            // is the point at which every source of truth has been tried and none of them
            // holds the missing ids. See UnreplayableSlotException.
            throw new UnreplayableSlotException(
                    "recovered store-and-forward symbol dictionary is incomplete and cannot be "
                            + "rebuilt from the surviving frames (likely a host crash tore its unsynced "
                            + "tail): the frames reference symbol ids below their own delta start, which "
                            + "were introduced by frames since acked and trimmed away, so nothing still "
                            + "holds them; the recovered dictionary holds only "
                            + (pd == null ? 0 : pd.size()) + " id(s) -- resend the affected data");
        }
        if (cursorEngine.hasRecoveredTailSymbols()) {
            // Reserve symbol IDs already defined by an unretired deferred tail
            // (including rolled-back frames behind [R]) so new commits appended
            // before the tail retires never reassign those IDs to different strings.
            int preTailSize = globalSymbolDictionary.size();
            cursorEngine.addRecoveredTailSymbolsTo(globalSymbolDictionary);
            if (globalSymbolDictionary.size() > preTailSize) {
                recoveredTailMirrorMaxSymbolId = globalSymbolDictionary.size() - 1;
            }
        }
        // Producer baseline == the coverage the replay will establish == the mirror's
        // sentDictCount once those frames have gone out. The first new frame therefore
        // starts its delta exactly at the tip, and the replay guard passes.
        sentMaxSymbolId = globalSymbolDictionary.size() - 1;
        // ...but the baseline now sits ABOVE pd.size() whenever the frames contributed
        // ids, so restore the write-ahead invariant right now rather than hoping a later
        // batch reaches high enough to do it. See healPersistedDictionary.
        healPersistedDictionary(pd);
    }

    /**
     * The symbol id below which the server already holds every dictionary entry,
     * used as {@code confirmedMaxId} when encoding a frame. In delta mode this is
     * the producer's monotonic sent watermark; in full-dict mode it is -1 so every
     * frame re-ships the dictionary from id 0.
     */
    private int symbolDeltaBaseline() {
        return deltaDictEnabled ? sentMaxSymbolId : -1;
    }

    private void rollbackRow() {
        if (currentTableBuffer != null) {
            currentTableBuffer.cancelCurrentRow();
            currentTableBuffer.rollbackUncommittedColumns();
        }
    }

    /**
     * Seals the current buffer and swaps to the other buffer.
     * Enqueues the sealed buffer for async sending.
     */
    private void sealAndSwapBuffer() {
        boolean isHaltedClose = closed && cursorSendLoop != null && cursorSendLoop.getTerminalError() != null;
        if (!sealAndSwapBuffer(!isHaltedClose)) {
            cursorSendLoop.checkError();
        }
    }

    private boolean sealAndSwapBuffer(boolean isBlocking) {
        if (!activeBuffer.hasData()) {
            return true; // Nothing to send
        }

        MicrobatchBuffer toSend = activeBuffer;
        toSend.seal();

        if (LOG.isDebugEnabled()) {
            LOG.debug("Sealing buffer [id={}, rows={}, bytes={}]", toSend.getBatchId(), toSend.getRowCount(), toSend.getBufferPos());
        }

        // Swap to the other buffer
        activeBuffer = (activeBuffer == buffer0) ? buffer1 : buffer0;

        // If the other buffer is still being sent, wait for it
        // Use a while loop to handle spurious wakeups and race conditions with the latch
        while (activeBuffer.isInUse()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Waiting for buffer recycle [id={}, state={}]", activeBuffer.getBatchId(), MicrobatchBuffer.stateName(activeBuffer.getState()));
            }
            boolean recycled = activeBuffer.awaitRecycled(30, TimeUnit.SECONDS);
            if (!recycled) {
                throw new LineSenderException("Timeout waiting for buffer to be recycled");
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("Buffer recycled [id={}, state={}]", activeBuffer.getBatchId(), MicrobatchBuffer.stateName(activeBuffer.getState()));
            }
        }

        // Reset the new active buffer
        int stateBeforeReset = activeBuffer.getState();
        if (LOG.isDebugEnabled()) {
            LOG.debug("Resetting buffer [id={}, state={}]", activeBuffer.getBatchId(), MicrobatchBuffer.stateName(stateBeforeReset));
        }
        activeBuffer.reset();

        // Hand off the sealed buffer to the cursor engine on the user thread
        // (durable mmap append, returns once published).
        try {
            toSend.markSending();
            long payloadAddr = toSend.getBufferPtr();
            int payloadLen = toSend.getBufferPos();
            boolean isDeferredFrame = isDeferredGroupFrame(payloadAddr, payloadLen);
            // Transactional mode tracks how the open transaction's frames pack
            // into segments; the first frame's placement depends on the active
            // segment's room before the append.
            boolean isTxnFrame = transactional && isDeferredFrame;
            long activeRemaining = isTxnFrame && txnSimSegments == 0
                    ? cursorEngine.activeSegment().capacityRemaining() : 0;
            long fsn = isBlocking
                    ? cursorEngine.appendBlocking(payloadAddr, payloadLen)
                    : cursorEngine.appendIfSpaceAvailable(payloadAddr, payloadLen);
            if (fsn < 0L) {
                toSend.markRecycled();
                return false;
            }
            // The frame is on the ring: a deferred frame opens or extends the group, and
            // a commit or rollback frame closes it. Every frame passes here, so the group
            // follows the ring even when a run of frames fails partway, and rollback(),
            // reset() and close() see every deferred frame that went out.
            if (!isDeferredFrame) {
                txnFirstFsn = -1L;
            } else if (!hasDeferredMessages) {
                txnFirstFsn = cursorEngine.publishedFsn();
            }
            hasDeferredMessages = isDeferredFrame;
            if (isTxnFrame) {
                recordTransactionFrame(payloadLen, activeRemaining);
            }
            toSend.markRecycled();
            if (schemaMode != Sender.SchemaMode.OFF) {
                long epochBase = fsnEpochBase;
                long recycleFloor = lastRecycleDurableFsn;
                long extFsn = epochBase + fsn;
                long now = backlogNanoClock.getAsLong();
                if (isDeferredFrame) {
                    // Deferred frames receive no server OK until the transaction
                    // commits or rolls back; track them against wire send
                    // progress so an idle open transaction never trips ACK backlog.
                    sendBacklog.onDeferredFramePublished(extFsn, now, sentFsn(epochBase, recycleFloor));
                } else {
                    sendBacklog.onFramePublished(extFsn, now, okFsn(epochBase, recycleFloor));
                }
            }
            return true;
        } catch (Throwable t) {
            // The cursor append failed synchronously on the user thread — the
            // payload never reached the engine, so no I/O thread will
            // recycle toSend. Recycle it here so a later flush can swap
            // back to it; flushPendingRows aborts its post-enqueue state
            // updates after this throw, so the rows of this frame stay intact
            // and the next batch re-emits them along with the full inline
            // schema and the symbol-dict delta the batch requires.
            if (toSend.isSending()) {
                toSend.markRecycled();
            } else if (toSend.isSealed()) {
                toSend.rollbackSealForRetry();
            }
            // Surface any I/O thread error first on blocking appends — appendBlocking
            // only throws on PAYLOAD_TOO_LARGE / durability / backpressure deadline,
            // while the I/O loop can have failed independently. On non-blocking
            // close-time appends, preserve the local disk/durability failure rather
            // than replacing it with an already-latched I/O loop error.
            if (isBlocking && cursorSendLoop != null) {
                cursorSendLoop.checkError();
            }
            throw new LineSenderException("cursor SF append failed", t);
        }
    }

    /**
     * Adds the rows a just-published FLAG_DEFER_COMMIT flush shipped to each
     * flushed table's open-transaction count, or forgets the open transaction
     * when the flush committed it.
     */
    private void accountTransactionRows(boolean deferred) {
        if (!deferred) {
            clearTransactionState();
            return;
        }
        for (int i = 0, n = flushTableBuffers.size(); i < n; i++) {
            accountTransactionTable(flushTableBuffers.getQuick(i));
        }
    }

    /**
     * Adds the rows of {@code table} that a just-published FLAG_DEFER_COMMIT frame
     * shipped to the table's open-transaction count. Call before the table's buffer
     * resets.
     */
    private void accountTransactionTable(QwpTableBuffer table) {
        long sentRows = table.getTxnSentRows();
        if (sentRows == 0) {
            txnTables.add(table);
        }
        table.setTxnSentRows(sentRows + table.getRowCount());
    }

    private void checkTablesFitServerLimit(ObjList<QwpTableBuffer> tables, long maxRows, long checkEpoch) {
        for (int i = 0, n = tables.size(); i < n; i++) {
            QwpTableBuffer first = tables.getQuick(i).getFirstSpelling();
            if (first.getTxnLimitCheckEpoch() == checkEpoch) {
                continue;
            }
            first.setTxnLimitCheckEpoch(checkEpoch);
            long rows = 0;
            for (QwpTableBuffer spelling = first; spelling != null; spelling = spelling.getNextSpelling()) {
                rows += spelling.getTxnSentRows() + spelling.getRowCount();
            }
            if (rows >= maxRows) {
                throw refuseTransactionOverLimit(first.getTableName(), rows, maxRows, first);
            }
        }
    }

    private void checkTransactionAcceptsRow() {
        if (!strictTransactional) {
            return;
        }
        checkTransactionNotRefused();
        if (txnBufferFull) {
            throw transactionTooLargeForClientBuffer("so the row was not added");
        }
        long maxRows = serverMaxUncommittedRowsOrDefault();
        // The server commits a table on its own once its uncommitted rows reach
        // maxRows, so a strict transaction holds at most maxRows - 1 rows per table.
        // The server counts the rows of every spelling of the table, the names that
        // differ only in letter case, as one table's: add up the rows of each, those
        // shipped in deferred frames and those still buffered. A table almost always
        // has one spelling.
        QwpTableBuffer firstSpelling = currentTableBuffer.getFirstSpelling();
        long rows = 1;
        for (QwpTableBuffer spelling = firstSpelling; spelling != null; spelling = spelling.getNextSpelling()) {
            rows += spelling.getTxnSentRows() + spelling.getRowCount();
        }
        if (rows > maxRows) {
            // The table already holds the limit without this row: the sender accepted the
            // rows under a higher limit, before it learned this one.
            throw refuseTransactionOverLimit(currentTableName, rows - 1, maxRows, firstSpelling);
        }
        if (rows == maxRows) {
            LineSenderException e = new TransactionTooLargeException("transaction too large for the server")
                    .put(" [table=").put(currentTableName)
                    .put(", rows=").put(rows)
                    .put(", maxUncommittedRows=").put(maxRows)
                    .put("]; the server commits a table's rows on its own once qwp.max.uncommitted.rows "
                            + "of them are uncommitted, which would split the transaction, so the row was "
                            + "not added.");
            if (firstSpelling.getNextSpelling() != null) {
                e.put(SPELLINGS_COUNT_TOGETHER);
            }
            throw e.put(" Raise qwp.max.uncommitted.rows on the server");
        }
        if (maxRows > txnMaxCheckedRows) {
            txnMaxCheckedRows = maxRows;
        }
    }

    /**
     * A strict flush() commits the open transaction, which the server commits as one only
     * while every table of it stays below qwp.max.uncommitted.rows. Each row was checked
     * against the limit the sender knew when the row was added. Once the sender learned a
     * lower one, as from a server that restarted with a lower setting, this checks every
     * table of the transaction against it, so that no commit goes out that the server
     * would refuse.
     */
    private void checkTransactionFitsServerLimit() {
        long maxRows = serverMaxUncommittedRowsOrDefault();
        if (maxRows >= txnMaxCheckedRows) {
            return;
        }
        long checkEpoch = ++txnLimitCheckEpoch;
        checkTablesFitServerLimit(txnTables, maxRows, checkEpoch);
        checkTablesFitServerLimit(pendingTables, maxRows, checkEpoch);
        txnMaxCheckedRows = maxRows;
    }

    /**
     * Records that the open strict transaction can no longer commit as one, because a
     * table of it already holds {@code rows} rows, at least the server's limit of
     * {@code maxRows} that the sender learned after it accepted them, and returns the
     * error to throw. The refusal sticks until the transaction ends.
     */
    private TransactionTooLargeException refuseTransactionOverLimit(
            CharSequence tableName,
            long rows,
            long maxRows,
            QwpTableBuffer firstSpelling
    ) {
        StringBuilder message = new StringBuilder(512)
                .append("transaction too large for the server [table=").append(tableName)
                .append(", rows=").append(rows)
                .append(", maxUncommittedRows=").append(maxRows)
                .append("]; the sender accepted these rows of the table before it learned the server's "
                        + "qwp.max.uncommitted.rows, at which the server commits a table's rows on its own, so the "
                        + "transaction cannot commit as one.");
        if (firstSpelling.getNextSpelling() != null) {
            message.append(SPELLINGS_COUNT_TOGETHER);
        }
        txnRefusal = message.append(" Call rollback() to discard it, and raise qwp.max.uncommitted.rows on the server")
                .toString();
        invalidateRowContract();
        return new TransactionTooLargeException(txnRefusal);
    }

    /**
     * Throws the refusal of the open strict transaction, if it has one. The I/O loop
     * reports a transaction the server refused by the FSN of its first frame; when that
     * is the open transaction, the refusal sticks until the transaction ends.
     */
    private void checkTransactionNotRefused() {
        if (txnRefusal == null && hasDeferredMessages) {
            // Both callers connect first, and the loop the frames went out on stays while
            // they are unacked: a symbol-dictionary recycle waits for a drained ring.
            CursorWebSocketSendLoop loop = cursorSendLoop;
            assert loop != null : "a sender with frames out has no I/O loop";
            if (loop.getRefusedTransactionFsn() == txnFirstFsn) {
                String serverMessage = loop.getRefusedTransactionMessage();
                txnRefusal = "transaction refused by the server"
                        + (serverMessage != null ? ": " + serverMessage + '.' : ".")
                        + " The sender accepted the transaction's rows before it learned the server's "
                        + "qwp.max.uncommitted.rows, and the transaction cannot commit as one. Call rollback() to "
                        + "discard it";
                invalidateRowContract();
            }
        }
        if (txnRefusal != null) {
            throw new TransactionTooLargeException(txnRefusal);
        }
    }

    /**
     * Forgets the open transaction: its tables' row counts, the client-buffer
     * simulation and the buffer-full latch. Called when a frame commits it or
     * the rollback frame discards it; O(tables in the transaction).
     */
    private void clearTransactionState() {
        for (int i = 0, n = txnTables.size(); i < n; i++) {
            txnTables.getQuick(i).setTxnSentRows(0);
        }
        txnTables.setPos(0);
        txnBufferFull = false;
        txnRefusal = null;
        txnMaxCheckedRows = 0;
        txnBytes = 0;
        isTxnRefusedAtShare = false;
        txnRefusedBytes = 0;
        txnRefusedCommitSegments = 0;
        txnRefusedLimitSegments = 0;
        txnRefusedMinTotalBytes = 0;
        txnRefusedSegments = 0;
        txnRefusedSharers = 0;
        txnRowsCommittedInParts = 0;
        txnSimSegments = 0;
        txnSimRemaining = 0;
    }

    /**
     * transaction=on: commits the frames of the open transaction already sent,
     * because the next flush does not fit beside them in the client buffer, which
     * cannot trim them before the server commits them. The transaction goes on
     * with the rows sent from here on, so it commits in parts, as it does when the
     * server commits a table at {@code qwp.max.uncommitted.rows}. Logs the first
     * part each transaction commits this way.
     */
    private void commitTransactionPart() {
        long rows = sentTransactionRows();
        long bytes = txnBytes;
        long committedRows = txnRowsCommittedInParts;
        sendCommitMessage();
        // sendCommitMessage() forgot the transaction, but it goes on.
        txnRowsCommittedInParts = committedRows + rows;
        if (committedRows == 0) {
            LOG.warn("the open transaction outgrew the client buffer, so the sender committed the {} rows it had "
                            + "already sent, and the rest of the transaction commits separately [transactionBytes={}, "
                            + "ringCapacityBytes={}]. A transaction=on transaction commits in parts when "
                            + "sf_max_total_bytes cannot hold it: raise sf_max_total_bytes or set sf_dir to keep such "
                            + "transactions whole, or use transaction=strict to refuse their rows instead. Logged once "
                            + "per transaction",
                    rows, bytes, cursorEngine.ringCapacityBytes());
        }
    }

    /**
     * Transactional mode: whether the ring under {@code sf_max_total_bytes} can hold
     * a flush's frames together with the open transaction's frames already on it
     * and, for a deferred flush, room for the frame that ends the transaction. The
     * server acks none of a transaction's frames before its commit, so the ring
     * cannot trim them; a transaction that does not fit would block its own commit.
     * A strict transaction keeps room for a commit that carries the rows still
     * pending when it ends, a transaction=on transaction for a bare commit frame:
     * it commits its frames with one when the next flush does not fit.
     * <p>
     * When other senders share the budget, as in a pool, they may all hold strict
     * transactions at once, so a strict transaction whose frames span segments must
     * also fit this sender's share ({@link CursorSendEngine#shareSegments(long)}).
     * <p>
     * Mirrors how the ring packs frames: frames never span segments, and a frame
     * that does not fit the current segment opens the next one. The flush's
     * frame sizes are derived the way flushPendingRows and the split publish
     * them; dictionary chunks of the full-dictionary fallback count as full
     * frames. Runs before anything of the flush is published, so a refusal
     * leaves the batch pending and the ring untouched. On a strict refusal it
     * records what the error reports (see {@link #recordTransactionRefusal}).
     */
    private boolean hasTransactionRoom(int cap, int deltaBaseline, int messageSize, boolean deferCommit) {
        CursorSendEngine engine = cursorEngine;
        long segmentPayload = segmentPayloadCapacity();
        int segments = txnSimSegments;
        long remaining = segments == 0 ? engine.activeSegment().capacityRemaining() : txnSimRemaining;
        long bytes = txnBytes;
        if (cap <= 0 || messageSize <= cap) {
            bytes += messageSize;
            if (segments == 0 || messageSize > remaining) {
                if (segments > 0 || messageSize > remaining) {
                    remaining = segmentPayload;
                }
                segments++;
            }
            remaining = Math.max(0, remaining - messageSize - MmapSegment.FRAME_HEADER_SIZE);
        } else {
            int baseline = deltaBaseline;
            if (!deltaDictEnabled && currentBatchMaxSymbolId > deltaBaseline
                    && !splitFramesFit(cap, deltaBaseline)
                    && splitFramesFit(cap, currentBatchMaxSymbolId)) {
                // The full-dictionary fallback ships the section as chunks of at
                // most cap bytes ahead of the table frames. Simulate all identical
                // cap-sized chunks in O(1) without allocating per chunk.
                long dictBytes = encoder.getSplitMessageSize(0, deltaBaseline, currentBatchMaxSymbolId)
                        - QwpConstants.HEADER_SIZE;
                long chunkPayload = Math.max(1, cap - QwpConstants.HEADER_SIZE - 16);
                long chunks = dictBytes / chunkPayload + 1;
                long chunkSize = cap;
                bytes += chunks * chunkSize;
                long slot = chunkSize + MmapSegment.FRAME_HEADER_SIZE;
                if (segments == 0) {
                    if (chunkSize <= remaining) {
                        segments = 1;
                        long fit = Math.min(chunks, (remaining - chunkSize) / slot + 1);
                        remaining = Math.max(0, remaining - fit * slot);
                        chunks -= fit;
                    } else {
                        remaining = 0;
                    }
                } else if (chunkSize <= remaining) {
                    long fit = Math.min(chunks, (remaining - chunkSize) / slot + 1);
                    remaining = Math.max(0, remaining - fit * slot);
                    chunks -= fit;
                }
                if (chunks > 0) {
                    long perSeg = chunkSize <= segmentPayload
                            ? (segmentPayload - chunkSize) / slot + 1
                            : 1L;
                    long fullSegs = (chunks - 1) / perSeg;
                    long lastSegFrames = chunks - fullSegs * perSeg;
                    long totalSegs = (long) segments + fullSegs + 1L;
                    segments = totalSegs > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) totalSegs;
                    remaining = Math.max(0, segmentPayload - lastSegFrames * slot);
                }
                baseline = currentBatchMaxSymbolId;
            }
            for (int i = 0, n = splitFrameBodyBytes.size(); i < n; i++) {
                long size = encoder.getSplitMessageSize(
                        splitFrameBodyBytes.getQuick(i), baseline, currentBatchMaxSymbolId);
                bytes += size;
                if (segments == 0 || size > remaining) {
                    if (segments > 0 || size > remaining) {
                        remaining = segmentPayload;
                    }
                    if (segments < Integer.MAX_VALUE) {
                        segments++;
                    }
                }
                remaining = Math.max(0, remaining - size - MmapSegment.FRAME_HEADER_SIZE);
                if (deltaDictEnabled && currentBatchMaxSymbolId > baseline) {
                    baseline = currentBatchMaxSymbolId;
                }
            }
        }
        if (deferCommit && !strictTransactional) {
            // Keep room for the bare commit or rollback frame that ends the
            // transaction: the next flush that does not fit commits it with one.
            bytes += COMMIT_FRAME_MAX_BYTES;
            if (segments == 0 || COMMIT_FRAME_MAX_BYTES > remaining) {
                if (segments > 0 || COMMIT_FRAME_MAX_BYTES > remaining) {
                    remaining = segmentPayload;
                }
                if (segments < Integer.MAX_VALUE) {
                    segments++;
                }
            }
            remaining = Math.max(0, remaining - COMMIT_FRAME_MAX_BYTES - MmapSegment.FRAME_HEADER_SIZE);
        }
        // The segments the transaction's frames span with this flush, without the
        // room kept for the commit.
        int frameSegments = segments;
        if (deferCommit && strictTransactional) {
            // Keep room for the commit: the rows pending when this transaction
            // ends are at most a frame's worth plus one row, which a split
            // ships as a few frames of at most cap bytes.
            long reserve = cap > 0 ? Math.min(cap, segmentPayload) : segmentPayload;
            for (int i = 0; i < STRICT_COMMIT_RESERVE_FRAMES; i++) {
                if (reserve > remaining) {
                    remaining = segmentPayload;
                    if (segments < Integer.MAX_VALUE) {
                        segments++;
                    }
                }
                remaining = Math.max(0, remaining - reserve - MmapSegment.FRAME_HEADER_SIZE);
            }
        }
        // Both bufferSegments and shareSegments below are floored at 2 (the two-segment
        // liveness working set every sender always gets), so any transaction fitting in
        // at most two segments always passes without consulting the shared budget.
        if (segments <= 2) {
            return true;
        }
        long capacity = engine.ringCapacityBytes();
        long bufferSegments = Math.max(2, capacity / engine.segmentSizeBytes());
        if (segments > bufferSegments) {
            if (strictTransactional) {
                // Only a larger buffer can take the transaction: one large enough
                // for this sender's share too once that bounds it, as it does a
                // transaction whose frames span segments.
                int sharers = frameSegments > 1 ? engine.budgetSharers() : 1;
                recordTransactionRefusal(bytes, segments, frameSegments, capacity, bufferSegments, sharers, false);
            }
            return false;
        }
        // Every sender sharing the budget may hold a strict transaction at the same
        // time, and none can trim one before the server commits it. Were each to size
        // its transaction against the whole budget, together they could fill it and
        // each commit would wait for room only another commit frees, so a transaction
        // counts only on its sender's share. One whose frames fit a single segment is
        // exempt: with its commit, a frame's worth of rows at most, it needs no more
        // than the two segments the budget grants every sender past its cap, and a
        // share smaller than its room for that commit would refuse even a batch that
        // fits one frame.
        if (strictTransactional && frameSegments > 1) {
            int sharers = engine.budgetSharers();
            if (sharers > 1) {
                long shareSegments = Math.max(2, engine.shareSegments(capacity, sharers));
                if (segments > shareSegments) {
                    recordTransactionRefusal(bytes, segments, frameSegments, capacity, shareSegments, sharers, true);
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * True for a frame that joins the open deferred group, and so the open
     * transaction: FLAG_DEFER_COMMIT set, and not the rollback control frame (which
     * also carries the flag). Every frame the producer publishes comes from the
     * encoder, so it starts with a QWP header.
     */
    private static boolean isDeferredGroupFrame(long payloadAddr, int payloadLen) {
        assert payloadLen >= QwpConstants.HEADER_SIZE
                && Unsafe.getUnsafe().getInt(payloadAddr) == QwpConstants.MAGIC_MESSAGE
                : "not a QWP frame [payloadLen=" + payloadLen + ']';
        byte flags = Unsafe.getUnsafe().getByte(payloadAddr + QwpConstants.HEADER_OFFSET_FLAGS);
        return (flags & QwpConstants.FLAG_DEFER_COMMIT) != 0 && (flags & QwpConstants.FLAG_ROLLBACK) == 0;
    }

    /**
     * Re-sizes the byte trigger {@link #effectiveAutoFlushBytes} from the frame
     * size the connection can carry: the smaller of the advertised
     * X-QWP-Max-Batch-Size and the payload a store-and-forward segment can hold.
     * <ul>
     *   <li>A positive {@code autoFlushBytes} is kept below 90% of that frame size;
     *   the 10% margin absorbs schema, dictionary and framing bytes that column
     *   bytes do not count. With nothing advertised only the segment bounds it,
     *   as an older server's limit is unknown.</li>
     *   <li>{@code autoFlushBytes == 0} (auto_flush_bytes=off) keeps the byte
     *   trigger off.</li>
     *   <li>{@link #AUTO_FLUSH_BYTES_AUTO} sets the trigger to 90% of the frame
     *   size, assuming the server's default cap when nothing is advertised, so
     *   that a batch never grows past what one frame can carry. The builder makes
     *   a sender with no other auto-flush trigger transactional, so this trigger
     *   never splits such a sender's flush into several commits.</li>
     * </ul>
     */
    private void recomputeFrameBudget() {
        long segmentPayload = segmentPayloadCapacity();
        int advertised = serverMaxBatchSize;
        long frameSize = Math.min(advertised > 0 ? advertised : FALLBACK_SERVER_MAX_BATCH_SIZE, segmentPayload);
        long budget = frameSize * 9 / 10;
        if (autoFlushBytes > 0) {
            long limit = advertised > 0 ? budget
                    : (segmentPayload == Long.MAX_VALUE ? Long.MAX_VALUE : segmentPayload * 9 / 10);
            effectiveAutoFlushBytes = (int) Math.min(autoFlushBytes, limit);
        } else if (autoFlushBytes == AUTO_FLUSH_BYTES_AUTO) {
            effectiveAutoFlushBytes = (int) budget;
        } else {
            effectiveAutoFlushBytes = 0;
        }
    }

    /**
     * Transactional mode: advances the client-buffer simulation by one
     * open-transaction frame that just reached the ring. {@code activeRemaining}
     * is the active segment's room before the append, needed for the
     * transaction's first frame.
     */
    private void recordTransactionFrame(int payloadLen, long activeRemaining) {
        txnBytes += payloadLen;
        if (txnSimSegments == 0) {
            txnSimRemaining = payloadLen > activeRemaining ? segmentPayloadCapacity() : activeRemaining;
            txnSimSegments = 1;
        } else if (payloadLen > txnSimRemaining) {
            txnSimRemaining = segmentPayloadCapacity();
            txnSimSegments++;
        }
        txnSimRemaining = Math.max(0, txnSimRemaining - payloadLen - MmapSegment.FRAME_HEADER_SIZE);
    }

    /**
     * Strict mode: records a flush the client buffer refused, for the errors that
     * report it: the size the transaction would have reached, the segments it needs
     * with the room for its commit and how many of them only that room needs, the
     * segments the refusing limit allows, whether that limit was this sender's
     * share, the senders whose shares bound the transaction (1 when none does),
     * and the smallest {@code sf_max_total_bytes} that holds the transaction given
     * the {@code capacity} it was checked against.
     */
    private void recordTransactionRefusal(
            long bytes,
            int segments,
            int frameSegments,
            long capacity,
            long limitSegments,
            int sharers,
            boolean isAtShare
    ) {
        isTxnRefusedAtShare = isAtShare;
        txnRefusedBytes = bytes;
        txnRefusedSegments = segments;
        txnRefusedCommitSegments = segments - frameSegments;
        txnRefusedLimitSegments = limitSegments;
        txnRefusedSharers = sharers;
        txnRefusedMinTotalBytes = cursorEngine.minTotalBytes(segments, capacity, sharers);
    }

    /**
     * Largest frame payload a store-and-forward segment can hold, or
     * {@link Long#MAX_VALUE} before an engine is attached.
     */
    private long segmentPayloadCapacity() {
        CursorSendEngine engine = cursorEngine;
        return engine == null
                ? Long.MAX_VALUE
                : engine.segmentSizeBytes() - MmapSegment.HEADER_SIZE - MmapSegment.FRAME_HEADER_SIZE;
    }

    /**
     * Rows the open transaction's deferred frames already sent, over all its tables.
     */
    private long sentTransactionRows() {
        long rows = 0;
        for (int i = 0, n = txnTables.size(); i < n; i++) {
            rows += txnTables.getQuick(i).getTxnSentRows();
        }
        return rows;
    }

    /**
     * The server's qwp.max.uncommitted.rows as its last handshake advertised it, or the
     * server default when it advertised none.
     */
    private long serverMaxUncommittedRowsOrDefault() {
        long maxRows = serverMaxUncommittedRows;
        return maxRows > 0 ? maxRows : QwpConstants.DEFAULT_SERVER_MAX_UNCOMMITTED_ROWS;
    }

    /**
     * The error for a strict transaction the client buffer, or this sender's share
     * of a buffer other senders share, cannot hold: the size the transaction would
     * have reached, the segments it needs, room for its commit included, against
     * those the limit allows, what was refused, and the settings that make room,
     * with the smallest {@code sf_max_total_bytes} that holds the transaction.
     */
    private LineSenderException transactionTooLargeForClientBuffer(String outcome) {
        CursorSendEngine engine = cursorEngine;
        // With sf_dir already set, setting it makes no room.
        boolean isMemoryMode = engine.sfDir() == null;
        LineSenderException e;
        if (isTxnRefusedAtShare) {
            int senders = txnRefusedSharers;
            e = new TransactionTooLargeException("transaction too large for this sender's share of the client buffer")
                    .put(" [transactionBytes=").put(txnRefusedBytes)
                    .put(", neededSegments=").put(txnRefusedSegments)
                    .put(", commitSegments=").put(txnRefusedCommitSegments)
                    .put(", shareSegments=").put(txnRefusedLimitSegments)
                    .put(", senders=").put(senders)
                    .put(", segmentBytes=").put(engine.segmentSizeBytes())
                    .put("]; the client holds a strict transaction until the server commits it, and the ").put(senders)
                    .put(" senders that share sf_max_total_bytes may each hold one at the same time, so a transaction "
                            + "that spans segments can count only on this sender's share, which cannot hold this one, ")
                    .put(outcome)
                    .put(isMemoryMode
                            ? ". Raise sf_max_total_bytes, lower sender_pool_max, or set sf_dir to keep the transaction "
                            + "on disk"
                            : ". Raise sf_max_total_bytes, or lower sender_pool_max")
                    .put(". The transaction and the room for its commit need an sf_max_total_bytes of at least ")
                    .put(txnRefusedMinTotalBytes);
        } else {
            e = new TransactionTooLargeException("transaction too large for the client buffer")
                    .put(" [transactionBytes=").put(txnRefusedBytes)
                    .put(", neededSegments=").put(txnRefusedSegments)
                    .put(", commitSegments=").put(txnRefusedCommitSegments)
                    .put(", bufferSegments=").put(txnRefusedLimitSegments)
                    .put(", segmentBytes=").put(engine.segmentSizeBytes())
                    .put("]; the client holds a strict transaction until the server commits it, and "
                            + "sf_max_total_bytes cannot hold this one, ").put(outcome)
                    .put(isMemoryMode
                            ? ". Raise sf_max_total_bytes, or set sf_dir to keep the transaction on disk"
                            : ". Raise sf_max_total_bytes")
                    .put(". The transaction and the room for its commit need an sf_max_total_bytes of at least ")
                    .put(txnRefusedMinTotalBytes);
            if (txnRefusedSharers > 1) {
                e.put(", which gives each of the ").put(txnRefusedSharers)
                        .put(" senders that share it a share that holds them");
            }
        }
        if (!isMemoryMode) {
            // The check counts the dictionary files as they stood: a sender that starts
            // adds one, and a new symbol can grow one by a whole append window.
            e.put(". Leave room on top for the symbol-dictionary files, which count against sf_max_total_bytes too "
                    + "and grow as senders start and new symbols arrive");
        }
        return e;
    }

    /**
     * Strict mode commits only on flush(), so closing the sender or returning a
     * pooled lease discards the open transaction. Logs it when the transaction holds
     * rows: a caller that relied on close() to commit, as a sender with auto-flush
     * triggers does, would otherwise lose them without a trace. Counts the rows
     * already sent in deferred frames and those still buffered; call it before
     * discardPendingRows() clears the latter.
     */
    private void warnDiscardedTransaction(String action) {
        long rows = pendingRowCount + sentTransactionRows();
        if (rows > 0) {
            LOG.warn("{} discarded an uncommitted transaction of {} rows: a strict transactional sender "
                    + "(transaction=strict, or one with no auto-flush trigger) commits only on flush(). Call "
                    + "flush() before close() to keep the rows, or ignore this if the discard is intentional",
                    action, rows);
        }
    }

    /**
     * Accumulates the current row.
     * Rows buffer until flush (explicit or auto-flush).
     */
    private void sendRow() {
        checkRecycleFailure();
        ensureConnected();
        if (transactional) {
            // Before nextRow(): a refusal leaves the row uncommitted, so the
            // at()/atNow() error path discards it and the transaction keeps the
            // rows accepted before it.
            checkTransactionAcceptsRow();
        }

        // Hard guard: a single row whose bytes exceed the server's wire cap
        // would flush as an oversize WS frame the server closes with
        // ws-close[1009]. nextRow() measures the row -- padding included,
        // since padding goes to the wire too -- inside its existing walk and
        // throws BEFORE committing, so the at()/atNow() error path can roll
        // back via rollbackRow() and prior committed rows in the batch stay
        // intact.
        // Snapshot the volatile cap ONCE, as flushPendingRows does. The I/O thread
        // lowers serverMaxBatchSize -- or clears it to 0 on a failover to a node that
        // advertises no cap -- mid-stream via applyServerBatchSizeLimit. Re-reading the
        // field across the guard and the throw could observe it drop to 0 between reads
        // and reject the row against a "cap" of 0, which actually means "no cap".
        int cap = serverMaxBatchSize;
        long bufferedNow = currentTableBuffer.nextRow(
                currentTableBufferSnapshotBytes, cap > 0 ? cap : Long.MAX_VALUE);
        if (activeSchemaBinding != null) {
            currentTableBuffer.getSchemaFreshness().onRowAccepted();
            if (activeSchemaBinding == UNRESOLVED_SCHEMA_BINDING) {
                activeSchemaBinding = currentTableBuffer.getSchemaBinding();
            }
        }

        // Interval off (0): no clock read on the row path at all.
        if (pendingRowCount == 0 && autoFlushIntervalNanos > 0) {
            firstPendingRowTimeNanos = nanoClock.getAsLong();
        }
        pendingRowCount++;
        if (!currentTableBuffer.isListedPending()) {
            currentTableBuffer.setListedPending(true);
            pendingTables.add(currentTableBuffer);
        }

        // Advance pendingBytes by the bytes the just-committed row added to
        // the current table. nextRow() accumulated the total during its
        // null-padding walk, so there is no second O(columns) walk needed here.
        // The per-row work stays O(numColumns of the current table) -- no
        // map walk, no scaling with the number of tables this sender has
        // seen across its lifetime.
        pendingBytes += bufferedNow - currentTableBufferSnapshotBytes;
        currentTableBufferSnapshotBytes = bufferedNow;

        if (shouldAutoFlush()) {
            flushPendingRows(transactional, true);
        }
    }

    /**
     * Checks if any auto-flush threshold is exceeded.
     */
    private boolean shouldAutoFlush() {
        if (pendingRowCount <= 0) {
            return false;
        }
        if (autoFlushRows > 0 && pendingRowCount >= autoFlushRows) {
            return true;
        }
        if (effectiveAutoFlushBytes > 0 && pendingBytes + pendingSymbolDictBytes >= effectiveAutoFlushBytes) {
            return true;
        }
        // pendingRowCount == 1: sendRow() just timestamped this very row, so its
        // age is ~0 and can never reach the (>= 1 ms) interval. Skipping the
        // clock read there saves one nanoTime() per flush for per-row flushers.
        if (autoFlushIntervalNanos > 0 && pendingRowCount > 1) {
            long ageNanos = nanoClock.getAsLong() - firstPendingRowTimeNanos;
            return ageNanos >= autoFlushIntervalNanos;
        }
        return false;
    }

    private long toMicros(long value, ChronoUnit unit) {
        switch (unit) {
            case NANOS:
                return value / 1000L;
            case MICROS:
                return value;
            case MILLIS:
                return value * 1000L;
            case SECONDS:
                return value * 1_000_000L;
            case MINUTES:
                return value * 60_000_000L;
            case HOURS:
                return value * 3_600_000_000L;
            case DAYS:
                return value * 86_400_000_000L;
            default:
                throw new LineSenderException("Unsupported time unit: " + unit);
        }
    }

    /**
     * Total buffered bytes across every per-table column buffer. Sums the
     * tableBuffers map with the same null-tolerant walk the old sendRow path
     * used. Currently dead in production code (the sendRow accounting was
     * inlined for tighter bookkeeping) but kept so
     * {@code QwpWebSocketSenderTest} can exercise the walk shape directly
     * and {@code QwpTotalBufferedBytesBenchmark} can quote it as the
     * baseline it benchmarks. Removing it would break both.
     */
    @TestOnly
    public long totalBufferedBytes() {
        long total = 0;
        ObjList<CharSequence> keys = tableBuffers.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            CharSequence tableName = keys.getQuick(i);
            if (tableName == null) {
                continue;
            }
            QwpTableBuffer tb = tableBuffers.get(tableName);
            if (tb != null) {
                total += tb.getBufferedBytes();
            }
        }
        return total;
    }

    private void validateTableName(CharSequence name) {
        if (name == null || !TableUtils.isValidTableName(name, MAX_TABLE_NAME_LENGTH)) {
            if (name == null || name.length() == 0) {
                throw new LineSenderException("table name cannot be empty");
            }
            if (name.length() > MAX_TABLE_NAME_LENGTH) {
                throw new LineSenderException("table name too long [maxLength=" + MAX_TABLE_NAME_LENGTH + "]");
            }
            // sanitize the rejected name before it reaches the message (and any log/terminal): a name that
            // failed validation can carry BOM/bidi/zero-width/control chars that would otherwise reorder, hide
            // or forge what a human reads, matching how the ILP name/error render escapes untrusted text
            throw new LineSenderException("table name contains illegal characters: ").putAsPrintable(name);
        }
    }

    public static final class Endpoint {
        public final String host;
        public final int port;

        public Endpoint(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    /**
     * Rebuilds a fresh {@link CursorSendEngine} on this sender's own slot, going
     * through the identical construct/quarantine code path
     * {@link Sender.LineSenderBuilder#build} uses.
     * <p>
     * The recycle keeps the slot owned across its swap: it takes the slot's
     * parent-anchored logical lock ({@link SlotLock#acquireLogical}, from the
     * live engine's slot directory) before it tears the outgoing stack down,
     * closes the outgoing engine without reclaiming that lock, calls
     * {@link #rebuild(SenderErrorHandler)} while still holding it, and releases
     * it once the fresh engine holds the slot's directory flock. A factory
     * therefore constructs on the slot WITHOUT taking the logical lock itself
     * (the engine constructor's directory-local lock is the only lock it takes),
     * and a colliding {@code build()} on the same {@code sf_dir}/{@code sender_id}
     * fails fast throughout the swap, exactly as it does against a live engine.
     */
    public interface EngineRebuildFactory {
        CursorSendEngine rebuild();

        /**
         * Rebuild with the sender's current user-supplied error handler ({@code null}
         * when only the default handler is installed), so a quarantine during the
         * rebuild reaches a handler installed after {@code build()}.
         */
        default CursorSendEngine rebuild(SenderErrorHandler liveHandler) {
            return rebuild();
        }
    }

    /**
     * A constant {@code Authorization} header value. Its identity as a type - not the value it yields - is
     * what {@link #hasDynamicCredential()} reads, so the drainer can apply the right terminal policy to a
     * {@code 401}. See {@link #fixedAuthHeader(String)}.
     */
    private static final class FixedAuthHeader implements Supplier<String> {
        private final String header;

        private FixedAuthHeader(String header) {
            this.header = header;
        }

        @Override
        public String get() {
            return header;
        }
    }

    /**
     * A dynamic {@code Authorization} header backed by an {@link HttpTokenProvider}. See
     * {@link #tokenProviderAuthHeader(HttpTokenProvider)}.
     */
    private static final class TokenProviderAuthHeader implements Supplier<String> {
        private static final String BEARER_PREFIX = "Bearer ";
        private final HttpTokenProvider provider;

        private TokenProviderAuthHeader(HttpTokenProvider provider) {
            this.provider = provider;
        }

        @Override
        public String get() {
            // Snapshot before validating: the concatenation below re-reads the sequence, and a provider is free
            // to reuse a mutable buffer, so validating the live sequence checks bytes the header need not carry.
            // See HttpTokenProvider.validateToken.
            CharSequence pulled = provider.getToken();
            String token = pulled == null ? null : pulled.toString();
            HttpTokenProvider.validateToken(token);
            return BEARER_PREFIX + token;
        }

        void onRejected(String presentedHeader, int httpStatus) {
            if (presentedHeader == null || !presentedHeader.startsWith(BEARER_PREFIX)) {
                return;
            }
            try {
                provider.onTokenRejected(presentedHeader.substring(BEARER_PREFIX.length()), httpStatus);
            } catch (RuntimeException e) {
                // The contract says it must not throw; a provider that does still gets its token re-pulled.
                LOG.debug("token provider onTokenRejected threw {}", e.getClass().getName());
            }
        }
    }

    /**
     * How far an abandoned symbol-dictionary recycle got, and therefore what
     * {@link #resumeRecycleIfPending()} must still do. See
     * {@link #recycleResume}.
     */
    private enum RecycleResume {
        NONE, CLOSE_LOOP, REBUILD
    }

    private final class ReconnectSupplier implements CursorWebSocketSendLoop.ReconnectFactory {
        /**
         * Optional caller-owned liveness gate. {@code null} means this factory
         * serves the foreground sender and aborts when the foreground I/O loop
         * stops. Non-null means the factory serves a {@code BackgroundDrainer}:
         * the drainer must be able to (re)connect during the sender's close
         * sequence (the drainer pool's graceful-drain window runs AFTER the
         * foreground loop is stopped), so its gate is the drainer's own stop
         * flag, supplied here, instead of the foreground loop's state.
         */
        private final java.util.function.BooleanSupplier abortCheck;
        private final String abortMessage;
        private int previousIdx = -1;

        private ReconnectSupplier() {
            this(null, null);
        }

        private ReconnectSupplier(java.util.function.BooleanSupplier abortCheck, String abortMessage) {
            this.abortCheck = abortCheck;
            this.abortMessage = abortMessage;
        }

        String abortMessage() {
            return abortCheck != null ? abortMessage : "sender closed during connect";
        }

        @Override
        public boolean hasDynamicCredential() {
            return QwpWebSocketSender.this.hasDynamicCredential();
        }

        /**
         * True when this factory serves a background drainer. Background
         * connects share buildAndConnect's endpoint walk and hostTracker
         * health state, but commit none of the foreground sender's
         * observable connection state and fire no connection events.
         */
        boolean isBackground() {
            return abortCheck != null;
        }

        boolean isAborted() {
            return abortCheck != null
                    ? abortCheck.getAsBoolean()
                    : (cursorSendLoop == null ? closed : !cursorSendLoop.isRunning());
        }

        @Override
        public WebSocketClient reconnect() {
            return buildAndConnect(this, null);
        }

        @Override
        public WebSocketClient reconnect(CursorWebSocketSendLoop.ConnectCancellation cancellation) {
            return buildAndConnect(this, cancellation);
        }
    }
}
