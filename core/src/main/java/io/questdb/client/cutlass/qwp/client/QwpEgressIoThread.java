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

import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketFrameHandler;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.std.Misc;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.str.Utf8s;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dedicated I/O thread that owns the client's {@link WebSocketClient} and drives
 * receive + decode off the user thread. The user thread submits a query via
 * {@link #submitQuery} and drains events via {@link #takeEvent} / {@link #releaseBuffer};
 * meanwhile the I/O thread is free to read and decode the next batch in parallel.
 * <p>
 * A small pool of {@link QwpBatchBuffer} instances (default: 4) holds decoded
 * batches in flight. When the pool is exhausted the I/O thread blocks on
 * {@link #freeBuffers} until the user releases a buffer. This gives natural
 * back-pressure -- if the consumer is slow, the I/O thread stops reading and
 * the kernel's TCP window closes on the server side.
 */
public class QwpEgressIoThread implements Runnable, WebSocketFrameHandler {

    private static final int DEFAULT_BUFFER_CAPACITY = 64 * 1024;
    private static final long POLL_TIMEOUT_MS = 100;
    private static final Object RELEASE_TOKEN = new Object();
    private final QwpResultBatchDecoder decoder = new QwpResultBatchDecoder();
    // Pool of reusable QueryEvent instances flowing back from the user thread
    // to the I/O thread. Producer = user thread (calls {@link #releaseEvent}
    // after a handler returns). Consumer = I/O thread (calls {@link #borrowEvent}
    // before publishing a RESULT_BATCH, RESULT_END or EXEC_DONE). Pre-filled at
    // construction so publishing the batches and the end of a query stays
    // allocation-free after warmup.
    private final QwpSpscQueue<QueryEvent> eventPool;
    // Events delivered from I/O thread (producer) to user thread (consumer):
    // RESULT_BATCH / RESULT_END / EXEC_DONE / QUERY_ERROR. Hot path of every
    // query. Purpose-built SPSC with spin-then-park avoids the ~2 microseconds
    // per offer/take that j.u.c.ArrayBlockingQueue burns on its ReentrantLock +
    // Condition pair for an empty queue hand-off.
    private final QwpSpscQueue<QueryEvent> events;
    // Pool of pre-allocated buffers. I/O thread takes, user thread releases.
    // Kept on ArrayBlockingQueue: the take uses a timeout to poll pending
    // cancels while waiting, a pattern the SPSC queue doesn't offer.
    private final BlockingQueue<QwpBatchBuffer> freeBuffers;
    // Pending CANCEL requestId set by the user thread via {@link #requestCancel}.
    // The I/O thread polls this between {@code receiveFrame} iterations; when
    // non-negative, it emits a CANCEL frame for that requestId and resets to -1.
    // Using AtomicLong (not volatile long) to guarantee 64-bit atomicity on all
    // supported JVMs.
    private final AtomicLong pendingCancelRequestId = new AtomicLong(-1L);
    // One-slot release latch: user thread offers a token from releaseBuffer
    // (producer), I/O thread drains it before returning from onBinaryMessage
    // (consumer). Holds the payload bytes in the WebSocket recv buffer steady
    // for the duration of the user handler, since in-place decode makes batch
    // pointers alias those bytes. Same SPSC reasoning as {@link #events} --
    // the I/O thread typically parks on this for the duration of the user's
    // onBatch callback, which is microseconds for a no-op consumer.
    private final QwpSpscQueue<Object> pendingRelease = new QwpSpscQueue<>(1);
    // Reusable request holder. The user thread mutates fields and offers the
    // same instance into {@link #requests} on every submit; the I/O thread
    // reads the fields synchronously in {@link #sendQueryRequest} and does not
    // retain a reference past that call. Reuse avoids a per-submit allocation
    // -- one in-flight query per client makes this safe: the worker that
    // mutates pendingRequest does not return from execute() before the I/O
    // thread has encoded the previous instance, or it was withdrawn
    // (withdrawRequest).
    private final QueryRequest pendingRequest = new QueryRequest();
    // Single-slot request queue (Phase-1 allows one in-flight query).
    private final BlockingQueue<QueryRequest> requests = new ArrayBlockingQueue<>(1);
    private final NativeBufferWriter sendScratch = new NativeBufferWriter();
    // Notified once when the I/O thread detects a transport- or protocol-level
    // terminal failure (onClose, truncated/unknown frames, send/receive
    // throwing). Distinct from per-query QUERY_ERROR, which leaves the
    // connection healthy and is delivered only through the events queue.
    private final TerminalFailureListener terminalFailureListener;
    private final WebSocketClient wsClient;
    // Per-query credit state (accessed only from the I/O thread).
    // creditEnabled == (initialCredit > 0); controls whether we emit CREDIT
    // replenish frames after each batch release.
    // Set true by closePool() before it drains freeBuffers / events, so any
    // user thread still inside releaseBuffer (or one that returns from onBatch
    // after close has run) sees closed == true and frees the buffer in place
    // instead of stranding it in a queue nobody will iterate again.
    // Volatile because the writer (close-caller thread) and reader (user
    // thread inside releaseBuffer) are different threads.
    private volatile boolean closed;
    private boolean creditEnabled;
    private boolean currentQueryDone;
    // query_flags of the in-flight request as it went on the wire, after the
    // client dropped the bits the server does not advertise. Tells the
    // terminator decoders which trailers to read. I/O thread only.
    private long currentQueryFlags;
    // Query being served. Stamped on the events of that query (QueryEvent.requestId);
    // connection-level events stay at QueryEvent.ANY_REQUEST.
    private long currentRequestId = -1L;
    // requestId of the last QUERY_REQUEST fully encoded into sendScratch. Once a
    // request's id is published here the I/O thread no longer reads the caller's
    // SQL text or bind scratch for it, so the caller may reuse them even while the
    // query itself is still running. -1 until the first request. Written by the
    // I/O thread only; volatile so the executing thread observes it.
    private volatile long encodedRequestId = -1L;
    private volatile boolean shutdown;

    public QwpEgressIoThread(WebSocketClient wsClient, int bufferPoolSize, TerminalFailureListener terminalFailureListener) {
        this.wsClient = wsClient;
        this.terminalFailureListener = terminalFailureListener;
        this.freeBuffers = new ArrayBlockingQueue<>(bufferPoolSize);
        // +2 reserves slots for a trailing RESULT_END and a synthetic error
        // frame the I/O thread may emit on shutdown, so a full buffer pool
        // never stalls the producer.
        this.events = new QwpSpscQueue<>(bufferPoolSize + 2);
        // Pool capacity must be at least (events capacity) + 2 so that even when
        // the events queue is full, the I/O thread can still borrow one event
        // (being filled between borrow and offer) while the user thread holds
        // another (between take and release). Pre-fill so the steady-state
        // publish path of batches and query ends never allocates.
        int eventPoolCapacity = bufferPoolSize + 4;
        this.eventPool = new QwpSpscQueue<>(eventPoolCapacity);
        for (int i = 0; i < eventPoolCapacity; i++) {
            eventPool.offer(new QueryEvent());
        }
        // Track allocations as we go so a partial-pool failure (e.g. native
        // OOM at iteration K) frees the K-1 buffers already in freeBuffers.
        // Without this, the half-built QwpEgressIoThread instance escapes the
        // failed constructor and is unreachable from QwpQueryClient.close(),
        // leaking those buffers' native scratches for the JVM's lifetime.
        try {
            for (int i = 0; i < bufferPoolSize; i++) {
                // add() throws on capacity violation, which is what we want here:
                // the queue was just allocated with capacity == bufferPoolSize so
                // every insertion must succeed. A silent drop via offer() would
                // leave the pool smaller than advertised.
                freeBuffers.add(new QwpBatchBuffer(DEFAULT_BUFFER_CAPACITY));
            }
        } catch (Throwable t) {
            for (QwpBatchBuffer b : freeBuffers) {
                b.close();
            }
            freeBuffers.clear();
            // sendScratch and decoder are field initializers that run BEFORE
            // this constructor body. NativeBufferWriter allocates 8 KiB native
            // immediately on construction; QwpResultBatchDecoder allocates
            // lazily on first decode but still owns native scratch over its
            // lifetime. Free both here so a partial-pool failure (native OOM
            // mid-loop) doesn't leak them along with the half-built instance.
            Misc.free(sendScratch);
            Misc.free(decoder);
            throw t;
        }
    }

    /**
     * Decodes a QUERY_ERROR payload of a request without
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION} into a
     * {@link QueryEvent}. Visible for testing. See
     * {@link #decodeError(long, int, long)}.
     */
    public static QueryEvent decodeError(long payload, int payloadLen) {
        return decodeError(payload, payloadLen, 0);
    }

    /**
     * Decodes a QUERY_ERROR payload into a {@link QueryEvent}. Visible for testing.
     * Body: {@code msg_kind(1) + request_id(8) + status(1) + msg_len(u16) + msg},
     * then {@code position(i32)} when {@code queryFlags} has
     * {@link QwpEgressMsgKind#QUERY_FLAG_ERROR_POSITION}, then
     * {@code service_account(varint_len + utf8)} when it has
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}, then
     * {@code error_source(u8)} when it has
     * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}. A frame that ends with the
     * message carries none of them. Bytes after the known fields are ignored.
     * <p>
     * Bound-checks msgLen against the actual payload: a hostile or buggy server
     * can encode msgLen=0xFFFF with a tiny payload, which would otherwise read
     * up to 65 KiB of native memory beyond the frame and surface it to the user
     * callback as a String. A frame that is too short for what it claims
     * decodes to a {@code STATUS_INTERNAL_ERROR} event that names the defect.
     */
    public static QueryEvent decodeError(long payload, int payloadLen, long queryFlags) {
        long payloadEnd = payload + payloadLen;
        long p = payload + QwpConstants.HEADER_SIZE + 1 + 8;
        if (p + 1 + 2 > payloadEnd) {
            return new QueryEvent().asError(WebSocketResponse.STATUS_INTERNAL_ERROR, "QUERY_ERROR frame truncated before msg_len");
        }
        byte status = Unsafe.getUnsafe().getByte(p);
        p += 1;
        int msgLen = Unsafe.getUnsafe().getShort(p) & 0xFFFF;
        p += 2;
        if (p + msgLen > payloadEnd) {
            return new QueryEvent().asError(WebSocketResponse.STATUS_INTERNAL_ERROR,
                    "QUERY_ERROR msg_len " + msgLen + " exceeds frame remainder " + (payloadEnd - p));
        }
        byte[] bytes = new byte[msgLen];
        for (int i = 0; i < msgLen; i++) {
            bytes[i] = Unsafe.getUnsafe().getByte(p + i);
        }
        String message = new String(bytes, StandardCharsets.UTF_8);
        p += msgLen;
        // A frame that ends with the message is a baseline frame, which the
        // server also sends for a request whose flags it could not read.
        if (p == payloadEnd) {
            return new QueryEvent().asError(status, message);
        }
        int position = QwpEgressMsgKind.NO_ERROR_POSITION;
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION) != 0) {
            if (p + Integer.BYTES > payloadEnd) {
                return new QueryEvent().asError(WebSocketResponse.STATUS_INTERNAL_ERROR,
                        "QUERY_ERROR frame truncated mid position [status=" + status + ", message=" + message + ']');
            }
            position = Unsafe.getUnsafe().getInt(p);
            p += Integer.BYTES;
        }
        final QueryEvent ev = new QueryEvent().asError(status, message, position);
        final TerminatorReader rd = new TerminatorReader("QUERY_ERROR", p, payloadEnd);
        try {
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0) {
                readServiceAccount(rd, ev);
            }
            if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_VARIABLES) != 0) {
                final byte errorSource = rd.int8("error_source");
                // the request names no other source: any other value is no answer to it
                if (errorSource != QwpEgressMsgKind.ERROR_SOURCE_SQL && errorSource != QwpEgressMsgKind.ERROR_SOURCE_VARIABLES) {
                    throw new QwpDecodeException("QUERY_ERROR error_source out of range: " + errorSource);
                }
                ev.errorSource = errorSource;
            }
        } catch (QwpDecodeException e) {
            return new QueryEvent().asError(WebSocketResponse.STATUS_INTERNAL_ERROR,
                    e.getMessage() + " [status=" + status + ", message=" + message + ']');
        }
        return ev;
    }

    /**
     * Decodes an EXEC_DONE payload into {@code ev}, which may be an event the
     * pool recycled, and returns it. Visible for testing. Body:
     * {@code msg_kind(1) + request_id(8) + op_type(1) + rows_affected(varint)},
     * then the statistics block when {@code queryFlags} has
     * {@link QwpEgressMsgKind#QUERY_FLAG_STATS}, then
     * {@code service_account(varint_len + utf8)} when it has
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}. Statements that produce
     * no rows carry no {@code row_count}, whatever the flags. Bytes after the
     * known fields are ignored.
     *
     * @throws QwpDecodeException if the frame ends inside a field the flags call
     *                            for, a varint does not fit in 64 bits, or the
     *                            service account is not valid UTF-8
     */
    public static QueryEvent decodeExecDone(QueryEvent ev, long payload, int payloadLen, long queryFlags) throws QwpDecodeException {
        TerminatorReader rd = new TerminatorReader("EXEC_DONE", payload + QwpConstants.HEADER_SIZE + 1 + 8, payload + payloadLen);
        byte opType = rd.int8("op_type");
        ev.asExecDone(opType, rd.varint("rows_affected"));
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_STATS) != 0) {
            readStats(rd, ev);
        }
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0) {
            readServiceAccount(rd, ev);
        }
        return ev;
    }

    /**
     * Decodes a RESULT_END payload into {@code ev}, which may be an event the
     * pool recycled, and returns it. Visible for testing. Body:
     * {@code msg_kind(1) + request_id(8) + final_seq(varint) + total_rows(varint)},
     * then {@code row_count(varint)} when {@code queryFlags} has
     * {@link QwpEgressMsgKind#QUERY_FLAG_COUNT_ROWS}, then the statistics block
     * when it has {@link QwpEgressMsgKind#QUERY_FLAG_STATS}, then
     * {@code designated_timestamp(i32)} when it has
     * {@link QwpEgressMsgKind#QUERY_FLAG_DESIGNATED_TIMESTAMP}, then
     * {@code service_account(varint_len + utf8)} when it has
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}. Bytes after the known
     * fields are ignored.
     *
     * @throws QwpDecodeException if the frame ends inside a field the flags call
     *                            for, a varint does not fit in 64 bits, the
     *                            designated timestamp is outside -1 to
     *                            {@link QwpConstants#MAX_COLUMNS_PER_TABLE} - 1,
     *                            where it can name no column of any result, or
     *                            the service account is not valid UTF-8
     */
    public static QueryEvent decodeResultEnd(QueryEvent ev, long payload, int payloadLen, long queryFlags) throws QwpDecodeException {
        TerminatorReader rd = new TerminatorReader("RESULT_END", payload + QwpConstants.HEADER_SIZE + 1 + 8, payload + payloadLen);
        rd.varint("final_seq");
        ev.asEnd(rd.varint("total_rows"));
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS) != 0) {
            ev.withRowCount(rd.varint("row_count"));
        }
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_STATS) != 0) {
            readStats(rd, ev);
        }
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP) != 0) {
            int index = rd.int32("designated_timestamp");
            // a result has at most MAX_COLUMNS_PER_TABLE columns, as the batch
            // decoder checks: any other value names no column of it
            if (index < QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP || index >= QwpConstants.MAX_COLUMNS_PER_TABLE) {
                throw new QwpDecodeException("RESULT_END designated_timestamp out of range: " + index);
            }
            ev.withDesignatedTimestampIndex(index);
        }
        if ((queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0) {
            readServiceAccount(rd, ev);
        }
        return ev;
    }

    @Override
    public void onBinaryMessage(long payloadPtr, int payloadLen) {
        if (payloadLen < QwpConstants.HEADER_SIZE + 1) {
            emitTerminalTransportError("server sent truncated frame");
            // Stop the receive loop; the framing is broken and any further bytes
            // would be misinterpreted relative to the expected message boundary.
            currentQueryDone = true;
            return;
        }
        byte msgKind = Unsafe.getUnsafe().getByte(payloadPtr + QwpConstants.HEADER_SIZE);
        if (msgKind == QwpEgressMsgKind.RESULT_BATCH) {
            handleResultBatch(payloadPtr, payloadLen);
        } else if (msgKind == QwpEgressMsgKind.RESULT_END) {
            decodeAndEmitResultEnd(payloadPtr, payloadLen);
            currentQueryDone = true;
        } else if (msgKind == QwpEgressMsgKind.EXEC_DONE) {
            decodeAndEmitExecDone(payloadPtr, payloadLen);
            currentQueryDone = true;
        } else if (msgKind == QwpEgressMsgKind.QUERY_ERROR) {
            decodeAndEmitError(payloadPtr, payloadLen);
            currentQueryDone = true;
        } else if (msgKind == QwpEgressMsgKind.CACHE_RESET) {
            // Server reached its configured soft cap on the connection-scoped
            // SYMBOL dict. Drop the dict on this side so the next RESULT_BATCH's
            // deltaStart lines up with the server's fresh counter. No
            // user-visible event -- CACHE_RESET never arrives between the
            // RESULT_BATCH / RESULT_END / EXEC_DONE / QUERY_ERROR of a query
            // and the user callback, only after it.
            handleCacheReset(payloadPtr, payloadLen);
        } else {
            emitTerminalTransportError("unknown msg_kind 0x" + Integer.toHexString(msgKind & 0xFF));
            currentQueryDone = true;
        }
    }

    @Override
    public void onClose(int code, String reason) {
        String msg = "server closed connection: code=" + code + " reason=" + reason;
        notifyTerminalFailure(msg);
        if (!currentQueryDone) {
            events.offer(new QueryEvent().asTransportError(WebSocketResponse.STATUS_INTERNAL_ERROR, msg));
            currentQueryDone = true;
        }
    }

    /**
     * Releases a buffer back to the I/O thread pool. Call after the user
     * handler finishes processing a {@code KIND_BATCH} event.
     * <p>
     * Also signals the release latch so the I/O thread, parked at the end of
     * {@code handleResultBatch}, can resume and let the WebSocket recv buffer
     * compact past the consumed frame.
     */
    public void releaseBuffer(QwpBatchBuffer buffer) {
        if (closed) {
            // closePool already drained and cleared freeBuffers; offering this
            // buffer back into the pool would strand it (no consumer left to
            // close it). Free its native scratch in place. The pendingRelease
            // queue is also abandoned -- the I/O thread that would have read
            // the token is gone.
            buffer.close();
            return;
        }
        // Invariant: at most bufferPoolSize buffers exist, so a slot is always
        // free when the user releases one. If offer ever fails we'd leak the
        // buffer's native scratch; close in place so an invariant violation
        // surfaces as a broken buffer rather than a slow native-memory leak.
        if (!freeBuffers.offer(buffer)) {
            buffer.close();
            return;
        }
        pendingRelease.offer(RELEASE_TOKEN);
        // Close race: closePool may have set closed AND drained freeBuffers
        // between our closed-check above and our offer. In that window the
        // buffer landed in a cleared-and-abandoned queue with no consumer.
        // Re-check after offer: if closed is now true and the buffer is
        // still in freeBuffers, remove it and close in place. remove() is
        // atomic on ArrayBlockingQueue, so if closePool's drain beat us to
        // it, remove returns false and we skip the double-close.
        if (closed && freeBuffers.remove(buffer)) {
            buffer.close();
        }
    }

    /**
     * Returns a consumed event to the pool for reuse. Called by the user thread
     * after the handler has processed the event. No-op when {@code event} is
     * null. When the pool is already at capacity (e.g. a cold path allocated a
     * fresh fallback event), the extra event is dropped and GC reclaims it.
     */
    public void releaseEvent(QueryEvent event) {
        if (event == null) {
            return;
        }
        event.reset();
        eventPool.offer(event);
    }

    /**
     * Queues a CANCEL frame for {@code requestId} to be sent by the I/O thread
     * between the next two {@code receiveFrame} iterations (typically within
     * {@link #POLL_TIMEOUT_MS}) once it serves that query. Safe to call from any
     * thread. If a CANCEL for the same (or another) requestId is already pending,
     * the newer id wins -- multiple concurrent cancels coalesce into one send.
     * See {@link #drainPendingCancel()} for a cancel of a query that has not been
     * sent yet, or has already ended.
     */
    public void requestCancel(long requestId) {
        pendingCancelRequestId.set(requestId);
    }

    @Override
    public void run() {
        try {
            while (!shutdown) {
                QueryRequest req;
                try {
                    req = requests.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    break;
                }
                if (req == null) continue;

                // Per-query state; accessed only from the I/O thread.
                currentQueryDone = false;
                currentRequestId = req.requestId;
                currentQueryFlags = req.queryFlags;
                creditEnabled = req.initialCredit > 0L;
                // The schema rides the first RESULT_BATCH (batch_seq == 0) of each
                // query; invalidate any schema left from the prior query so a
                // continuation batch can't bind rows to a stale schema.
                decoder.resetQuerySchema();
                // The upgrade fixed the connection's version; every RESULT_BATCH
                // carries it.
                decoder.setNegotiatedVersion(wsClient.getServerQwpVersion());
                sendQueryRequest(req);

                while (!currentQueryDone && !shutdown) {
                    // onBinaryMessage (on this same thread) sets currentQueryDone.
                    wsClient.receiveFrame(this, (int) POLL_TIMEOUT_MS);
                    drainPendingCancel();
                }
            }
        } catch (Throwable t) {
            String msg = "I/O thread failure: " + t.getMessage();
            notifyTerminalFailure(msg);
            emitTransportErrorBlocking(msg);
        } finally {
            // Wake any user thread blocked on events.take(). Without this, a close()
            // (or any abnormal exit) while a user thread is mid-execute() would let
            // takeEvent() block forever -- once the I/O thread is gone, no further
            // events arrive on the queue.
            // Publish on shutdown even if idle: the dispatch thread can submit a request just as
            // this loop exits, before it observes the client's sticky stop request. It must still
            // find a terminal event rather than wait forever on an I/O thread that has already gone.
            if (!currentQueryDone || shutdown) {
                String msg = shutdown
                        ? "I/O thread shut down with query in flight"
                        : "I/O thread terminated with query in flight";
                if (shutdown) {
                    // User-driven close. Emit a plain query error (KIND_ERROR): the
                    // user initiated the shutdown, we do not want failover to fire on
                    // their behalf.
                    emitError(WebSocketResponse.STATUS_INTERNAL_ERROR, msg);
                } else {
                    notifyTerminalFailure(msg);
                    emitTransportErrorBlocking(msg);
                }
                currentQueryDone = true;
            }
        }
    }

    /**
     * Returns {@code true} once the {@code QUERY_REQUEST} for {@code requestId}
     * has been encoded, after which the I/O thread no longer reads the SQL text or
     * bind payload that {@link #submitQuery} handed it.
     */
    public boolean isRequestEncoded(long requestId) {
        return encodedRequestId == requestId;
    }

    /**
     * Signals shutdown. Does not join the thread -- caller handles that.
     */
    public void shutdown() {
        shutdown = true;
    }

    /**
     * Blocking submission of a query. Called by the user thread. {@code initialCredit}
     * is the client-advertised send-ahead budget in bytes -- 0 means "unbounded"
     * (server streams without flow control, Phase-1 default); any positive value
     * asks the server to suspend once it has emitted that many bytes and wait
     * for a CREDIT frame.
     * <p>
     * The {@code bindPayloadPtr} / {@code bindPayloadLen} range holds the
     * pre-encoded per-bind wire bytes (type code + null flag + value, one
     * sequence per bind) produced on the user thread by
     * {@link QwpBindValues}. The I/O thread reads this range synchronously
     * during {@link #sendQueryRequest} and does not retain a reference after
     * the send completes. {@code bindCount} is the number of binds the
     * payload contains; zero when the user supplied no binds.
     * <p>
     * {@code queryFlags} are the bits the request carries, which the server
     * must advertise; zero sends no {@code query_flags} trailer. {@code timeoutMs}
     * goes on the wire only with {@link QwpEgressMsgKind#QUERY_FLAG_TIMEOUT},
     * {@code skipRows} only with {@link QwpEgressMsgKind#QUERY_FLAG_SKIP_ROWS} and
     * {@code maxRows} only with {@link QwpEgressMsgKind#QUERY_FLAG_MAX_ROWS}; all
     * must be non-negative. {@code serviceAccount} goes on the wire only with
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}, null as the empty
     * name, and {@code variables} only with
     * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}. This thread reads both until
     * {@link #isRequestEncoded} holds.
     */
    public void submitQuery(
            CharSequence sql,
            long requestId,
            long initialCredit,
            int bindCount,
            long bindPayloadPtr,
            long bindPayloadLen,
            long queryFlags,
            long timeoutMs,
            long skipRows,
            long maxRows,
            CharSequence serviceAccount,
            CharSequence variables
    ) throws InterruptedException {
        pendingRequest.sql = sql;
        pendingRequest.requestId = requestId;
        pendingRequest.initialCredit = initialCredit;
        pendingRequest.bindCount = bindCount;
        pendingRequest.bindPayloadPtr = bindPayloadPtr;
        pendingRequest.bindPayloadLen = bindPayloadLen;
        pendingRequest.queryFlags = queryFlags;
        pendingRequest.timeoutMs = timeoutMs;
        pendingRequest.skipRows = skipRows;
        pendingRequest.maxRows = maxRows;
        pendingRequest.serviceAccount = serviceAccount;
        pendingRequest.variables = variables;
        requests.put(pendingRequest);
    }

    /**
     * Blocking pop of the next event. Called by the user thread during {@code execute()}.
     */
    public QueryEvent takeEvent() throws InterruptedException {
        return events.take();
    }

    /**
     * Pops the next event, waiting at most until the absolute
     * {@link System#nanoTime()} {@code deadlineNanos}. Returns {@code null} when
     * the deadline passes with no event available. Called by the user thread
     * while it stops an I/O thread it gave up on, releasing what that thread
     * still publishes.
     */
    public QueryEvent takeEvent(long deadlineNanos) throws InterruptedException {
        return events.take(deadlineNanos);
    }

    /**
     * Takes back the request {@code requestId} that {@link #submitQuery} queued,
     * provided this thread has not picked it up yet. Returns {@code true} when it
     * was still queued: it is never sent, and the caller may reuse its SQL text
     * and bind payload at once. Returns {@code false} when this thread has it;
     * it reads them until {@link #isRequestEncoded} holds. Removal and pick-up
     * are atomic with respect to each other.
     */
    public boolean withdrawRequest(long requestId) {
        return pendingRequest.requestId == requestId && requests.remove(pendingRequest);
    }

    /**
     * Reads the {@code service_account} trailer of
     * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT} into {@code ev}: a
     * varint length, then as many bytes of UTF-8, none for the user the
     * connection authenticated as.
     */
    private static void readServiceAccount(TerminatorReader rd, QueryEvent ev) throws QwpDecodeException {
        final long len = rd.varint("service_account length");
        final long lo = rd.bytes("service_account", len);
        ev.serviceAccount.clear();
        if (!Utf8s.utf8ToUtf16(lo, lo + len, ev.serviceAccount)) {
            ev.serviceAccount.clear();
            throw new QwpDecodeException(rd.frame + " service_account is not valid UTF-8");
        }
        ev.hasServiceAccount = true;
    }

    /**
     * Reads the statistics block of {@link QwpEgressMsgKind#QUERY_FLAG_STATS}:
     * {@code compile_ns, execute_ns, count_ns, client_wait_ns} as varints and
     * the {@code stats_flags} byte. Flag bits other than
     * {@link QwpEgressMsgKind#STATS_FLAG_JIT_COMPILED} are reserved and ignored.
     */
    private static void readStats(TerminatorReader rd, QueryEvent ev) throws QwpDecodeException {
        long compileNanos = rd.varint("compile_ns");
        long executeNanos = rd.varint("execute_ns");
        long countNanos = rd.varint("count_ns");
        long clientWaitNanos = rd.varint("client_wait_ns");
        byte statsFlags = rd.int8("stats_flags");
        ev.withStats(compileNanos, executeNanos, countNanos, clientWaitNanos,
                (statsFlags & QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED) != 0);
    }

    /**
     * Takes a pre-allocated {@link QueryEvent} from the pool for the I/O thread
     * to populate before offering to {@link #events}. Falls back to a fresh
     * allocation if the pool is momentarily empty -- under normal flow the pool
     * is sized above the events-queue capacity so the fallback never fires, but
     * defensive allocation keeps the I/O thread making progress if accounting
     * drifts on a cold path.
     */
    private QueryEvent borrowEvent() {
        QueryEvent ev = eventPool.poll();
        if (ev != null) {
            return ev;
        }
        return new QueryEvent();
    }

    private void decodeAndEmitError(long payload, int payloadLen) {
        QueryEvent ev = decodeError(payload, payloadLen, currentQueryFlags);
        events.offer(ev.forRequest(currentRequestId));
    }

    /**
     * Surfaces an EXEC_DONE as a {@link QueryEvent#KIND_EXEC_DONE} event taken
     * from the pool. A frame that ends inside a field, or carries a varint that
     * does not fit in 64 bits, is a terminal transport error rather than an
     * EXEC_DONE with a partial value. The event borrowed for such a frame stays
     * out of the pool: only the user thread returns events to it.
     */
    private void decodeAndEmitExecDone(long payload, int payloadLen) {
        try {
            events.offer(decodeExecDone(borrowEvent(), payload, payloadLen, currentQueryFlags).forRequest(currentRequestId));
        } catch (QwpDecodeException e) {
            emitTerminalTransportError(e.getMessage());
        }
    }

    /**
     * Surfaces a RESULT_END as a {@link QueryEvent#KIND_END} event taken from
     * the pool. A frame that ends inside a field, or carries a varint that does
     * not fit in 64 bits, is a terminal transport error rather than a RESULT_END
     * with a partial value. The event borrowed for such a frame stays out of
     * the pool: only the user thread returns events to it.
     */
    private void decodeAndEmitResultEnd(long payload, int payloadLen) {
        try {
            events.offer(decodeResultEnd(borrowEvent(), payload, payloadLen, currentQueryFlags).forRequest(currentRequestId));
        } catch (QwpDecodeException e) {
            emitTerminalTransportError(e.getMessage());
        }
    }

    /**
     * Flushes the pending cancel (if any) to the wire. Called from the I/O
     * thread at every loop boundary so a cancel set by a user thread reaches
     * the server regardless of whether the I/O thread was waiting on a frame
     * or on a free buffer.
     * <p>
     * Only a cancel of the query being served goes out. One for a later query
     * stays pending: the user thread can queue that query, and cancel it, while
     * this thread still works through an earlier query whose {@code execute()}
     * stopped waiting for it. Sent now, the CANCEL would reach the server before
     * the query does, and the server drops a cancel of a query it does not know.
     * One for an earlier query, which has already ended, is dropped. Request ids
     * only grow, so comparing them tells the three apart.
     */
    private void drainPendingCancel() {
        long id = pendingCancelRequestId.get();
        if (id < 0L || id > currentRequestId) {
            return;
        }
        // The CAS keeps a cancel the user thread set meanwhile, which is newer.
        if (pendingCancelRequestId.compareAndSet(id, -1L) && id == currentRequestId) {
            sendCancel(id);
        }
    }

    private void emitError(byte status, String message) {
        events.offer(new QueryEvent().asError(status, message));
    }

    /**
     * Emits a {@code KIND_TRANSPORT_ERROR} event AND latches the client's
     * terminal-failure state. Use for transport- or protocol-level faults
     * where the WebSocket is no longer usable (server close, send/recv
     * exception, decoder out of sync). Per-query {@code QUERY_ERROR} still
     * goes through {@link #emitError}, since the connection remains healthy
     * after one. The event-kind split means {@code execute()} classifies
     * the failure by the event kind, not by peeking at the terminal-failure
     * latch -- the latch stays strictly for short-circuiting subsequent
     * {@code execute()} calls on a broken client.
     */
    private void emitTerminalTransportError(String message) {
        notifyTerminalFailure(message);
        events.offer(new QueryEvent().asTransportError(WebSocketResponse.STATUS_INTERNAL_ERROR, message));
    }

    /**
     * Like {@link #emitError} but emits a {@code KIND_TRANSPORT_ERROR} event
     * rather than {@code KIND_ERROR}, and retries until the event is enqueued.
     * Used on transport-failure paths where the WebSocket is torn down and
     * the user thread needs to be woken so failover can kick in.
     */
    private void emitTransportErrorBlocking(String message) {
        QueryEvent ev = new QueryEvent().asTransportError(WebSocketResponse.STATUS_INTERNAL_ERROR, message);
        while (!events.offer(ev)) {
            // Events queue is bounded; the consumer side (user thread) drains
            // steadily under a cooperative shutdown. Yield between retries so
            // we don't busy-spin while the consumer is scheduled.
            Thread.yield();
            if (Thread.currentThread().isInterrupted()) {
                // Restore the interrupt and abandon the error publish. Caller
                // paths that rely on the error reaching the user may see a
                // silent drop -- acceptable under explicit interrupt.
                return;
            }
        }
    }

    /**
     * Decodes a {@code CACHE_RESET} frame body and clears the indicated
     * connection-scoped caches on the client side. Body is a single byte mask;
     * bit 0 = SYMBOL dict is the only bit defined.
     */
    private void handleCacheReset(long payloadPtr, int payloadLen) {
        int bodyStart = QwpConstants.HEADER_SIZE + 1; // msg_kind byte consumed by caller
        if (payloadLen < bodyStart + 1) {
            emitTerminalTransportError("CACHE_RESET frame truncated before reset_mask");
            currentQueryDone = true;
            return;
        }
        byte resetMask = Unsafe.getUnsafe().getByte(payloadPtr + bodyStart);
        decoder.applyCacheReset(resetMask);
    }

    private void handleResultBatch(long payloadPtr, int payloadLen) {
        QwpBatchBuffer buf;
        try {
            // Poll rather than take so a pending cancel set by the user thread
            // still gets flushed while the I/O thread is waiting for the user
            // to release a buffer. Without this, an app that never releases
            // (or sleeps in its handler) would wedge the cancel path -- the
            // server never sees the CANCEL and keeps on streaming.
            buf = freeBuffers.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            while (buf == null && !shutdown) {
                drainPendingCancel();
                buf = freeBuffers.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
            if (buf == null) return;
        } catch (InterruptedException ie) {
            return;
        }
        // Decode in place: column layouts reference payloadPtr (the WebSocket recv
        // buffer) directly, skipping the previous per-batch memcpy into buf.scratchAddr.
        try {
            decoder.decode(buf, payloadPtr, payloadLen);
        } catch (QwpDecodeException e) {
            // Includes QwpProtocolVersionException: a version byte other than
            // the negotiated one mid-stream is frame corruption (the upgrade-time
            // version is fixed for the connection), so it routes through the same
            // transient transport-error path as any other decode failure.
            // The connect loop reconnects elsewhere; per failover.md §6 a
            // server that consistently emits garbage will surface as
            // round-exhaustion eventually.
            if (!freeBuffers.offer(buf)) {
                buf.close();
            }
            emitTerminalTransportError("decode failure: " + e.getMessage());
            currentQueryDone = true;
            return;
        }
        events.offer(borrowEvent().asBatch(buf).forRequest(currentRequestId));
        // Park on the release latch. Returning sooner would let receiveFrame
        // compact the WebSocket recv buffer, overwriting the bytes that the
        // user-visible column pointers still reference. User thread's
        // releaseBuffer offers the token that unblocks this take.
        //
        // Wait uninterruptibly: if close() interrupts us here we MUST NOT
        // unwind back to tryParseFrame, because the next receive's
        // compactRecvBuffer (Vect.memmove) and recv write over the bytes the
        // user's column pointers still alias inside recv-buf. A premature
        // unwind on interrupt is the close()-during-onBatch UAF: the user
        // thread's onBatch reads garbage mid-call.
        // Stay parked; close()'s 5-second join timeout will abandon the
        // I/O thread (the documented timeout-leak path), but only AFTER
        // the user's onBatch has finished -- no UAF.
        boolean interrupted = false;
        while (true) {
            try {
                pendingRelease.take();
                break;
            } catch (InterruptedException ie) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        // Credit replenish: the user is done with the batch, so the recv-buffer
        // bytes are free. Tell the server it can stream {@code payloadLen} more
        // bytes. No-op when the query wasn't started under flow control.
        if (creditEnabled) {
            sendCredit(currentRequestId, payloadLen);
        }
    }

    private void notifyTerminalFailure(String message) {
        if (terminalFailureListener != null) {
            try {
                terminalFailureListener.onTerminalFailure(WebSocketResponse.STATUS_INTERNAL_ERROR, message);
            } catch (Throwable ignored) {
                // Listener must not bring down the I/O thread. A first-failure-wins
                // CAS in the listener cannot throw in practice; defensive anyway.
            }
        }
    }

    /**
     * Builds and transmits a CANCEL frame on the WebSocket. Wire format:
     * {@code msg_kind(0x14) + request_id(u64)}.
     */
    private void sendCancel(long requestId) {
        sendScratch.reset();
        sendScratch.putByte(QwpEgressMsgKind.CANCEL);
        sendScratch.putLong(requestId);
        wsClient.sendBinary(sendScratch.getBufferPtr(), sendScratch.getPosition());
        sendScratch.reset();
    }

    /**
     * Builds and transmits a CREDIT frame on the WebSocket. Wire format:
     * {@code msg_kind(0x15) + request_id(u64) + additional_bytes(varint)}.
     */
    private void sendCredit(long requestId, long additionalBytes) {
        sendScratch.reset();
        sendScratch.putByte(QwpEgressMsgKind.CREDIT);
        sendScratch.putLong(requestId);
        sendScratch.putVarint(additionalBytes);
        wsClient.sendBinary(sendScratch.getBufferPtr(), sendScratch.getPosition());
        sendScratch.reset();
    }

    /**
     * Builds and transmits a QUERY_REQUEST frame on the WebSocket.
     * The bind payload, if any, is copied straight from the user thread's
     * {@link QwpBindValues} scratch into the send buffer; no per-bind encoding
     * happens on this thread.
     */
    private void sendQueryRequest(QueryRequest req) {
        sendScratch.reset();
        sendScratch.putByte(QwpEgressMsgKind.QUERY_REQUEST);
        sendScratch.putLong(req.requestId);
        // putString writes varint(utf8 length) + utf8 bytes in one pass,
        // straight into the native send buffer -- no intermediate byte[].
        sendScratch.putString(req.sql);
        sendScratch.putVarint(req.initialCredit); // 0 = unbounded (Phase-1 default)
        sendScratch.putVarint(req.bindCount);
        if (req.bindCount > 0 && req.bindPayloadLen > 0) {
            sendScratch.putBlockOfBytes(req.bindPayloadPtr, req.bindPayloadLen);
        }
        // Optional query_flags trailer; omitted when zero so a baseline frame
        // stays byte-identical and the server defaults the flags to 0. The
        // timeout and row-window values follow the flags in ascending order of
        // their bits.
        if (req.queryFlags != 0) {
            sendScratch.putVarint(req.queryFlags);
            // Flag-gated fields follow the flags in flag-bit order.
            if ((req.queryFlags & QwpEgressMsgKind.QUERY_FLAG_TIMEOUT) != 0) {
                sendScratch.putVarint(req.timeoutMs);
            }
            if ((req.queryFlags & QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS) != 0) {
                sendScratch.putVarint(req.skipRows);
            }
            if ((req.queryFlags & QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS) != 0) {
                sendScratch.putVarint(req.maxRows);
            }
            if ((req.queryFlags & QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) != 0) {
                // varint(utf8 length) + utf8; null writes the empty name
                sendScratch.putString(req.serviceAccount);
            }
            if ((req.queryFlags & QwpEgressMsgKind.QUERY_FLAG_VARIABLES) != 0) {
                sendScratch.putString(req.variables);
            }
        }
        // The request no longer references the caller's SQL text or bind scratch.
        encodedRequestId = req.requestId;
        wsClient.sendBinary(sendScratch.getBufferPtr(), sendScratch.getPosition());
        sendScratch.reset();
    }

    /**
     * Frees native scratch owned by the pool. Call after the thread has terminated.
     * <p>
     * Drains any unconsumed batch events still in the events queue and closes
     * their buffers. Without this, a close() that races with an in-flight query
     * would leak the {@link QwpBatchBuffer} native scratches that were enqueued
     * but never consumed.
     * <p>
     * Pushes a final sentinel error onto the events queue so any user thread
     * blocked on {@link #takeEvent} (or that returns from a handler after the
     * pool has been drained) wakes up with a clear error rather than blocking
     * forever on an empty queue.
     */
    void closePool() {
        // Set closed BEFORE draining so a user thread that returns from
        // onBatch concurrently and calls releaseBuffer sees closed=true and
        // frees the buffer in place rather than offering it into a queue
        // we're about to clear. Volatile write pairs with the volatile read
        // in releaseBuffer.
        closed = true;
        Misc.free(sendScratch);
        Misc.free(decoder);
        QueryEvent ev;
        while ((ev = events.poll()) != null) {
            if (ev.kind == QueryEvent.KIND_BATCH && ev.buffer != null) {
                ev.buffer.close();
            }
        }
        for (QwpBatchBuffer b : freeBuffers) {
            b.close();
        }
        freeBuffers.clear();
        // The events queue capacity is bufferPoolSize + 2 with no consumer competing
        // for slots after the I/O thread has joined, so offer is guaranteed to succeed.
        events.offer(new QueryEvent().asError(WebSocketResponse.STATUS_INTERNAL_ERROR, "QwpQueryClient closed"));
    }

    @FunctionalInterface
    public interface TerminalFailureListener {
        void onTerminalFailure(byte status, String message);
    }

    /**
     * Mutable request holder reused across submits. Safe to reuse because at
     * most one query is in flight per client: the worker thread mutates fields
     * and offers the instance into {@link #requests}, and does not return from
     * {@code execute()} before this thread has encoded the instance (see
     * {@link #isRequestEncoded}) or the worker withdrew it
     * ({@link #withdrawRequest}).
     */
    private static final class QueryRequest {
        int bindCount;
        long bindPayloadLen;
        long bindPayloadPtr;
        long initialCredit;
        long maxRows;
        long queryFlags;
        long requestId;
        CharSequence serviceAccount;
        long skipRows;
        CharSequence sql;
        long timeoutMs;
        CharSequence variables;
    }

    /**
     * Bounds-checked cursor over the body of a terminator frame (RESULT_END,
     * EXEC_DONE) or the trailers of a QUERY_ERROR. Every read fails with a
     * {@link QwpDecodeException} that names the frame and the field, rather than
     * read past the frame or return a partial value.
     */
    private static final class TerminatorReader {
        private final String frame;
        private final long limit;
        private long p;

        TerminatorReader(String frame, long p, long limit) {
            this.frame = frame;
            this.p = p;
            this.limit = limit;
        }

        /**
         * Reads past a field of {@code len} bytes and returns the address of its
         * first byte. A length that runs past the frame, or that the varint
         * decoded negative, fails.
         */
        long bytes(String field, long len) throws QwpDecodeException {
            if (len < 0 || len > limit - p) {
                throw new QwpDecodeException(frame + " frame truncated mid " + field);
            }
            final long lo = p;
            p += len;
            return lo;
        }

        /**
         * Reads a little-endian int32, as the server writes the fixed-width
         * trailers.
         */
        int int32(String field) throws QwpDecodeException {
            if (p + Integer.BYTES > limit) {
                throw new QwpDecodeException(frame + " frame truncated " + (p < limit ? "mid " : "before ") + field);
            }
            int value = Unsafe.getUnsafe().getInt(p);
            p += Integer.BYTES;
            return value;
        }

        byte int8(String field) throws QwpDecodeException {
            if (p >= limit) {
                throw new QwpDecodeException(frame + " frame truncated before " + field);
            }
            return Unsafe.getUnsafe().getByte(p++);
        }

        /**
         * Reads an unsigned LEB128 varint of at most 10 bytes. On byte 10 only
         * bit 0 of the data still fits in a long: a hostile server must not
         * drive the shift past 63, where Java's {@code <<} masks the count to
         * 6 bits and wraps the high bytes back into the low bits, producing a
         * wildly wrong value.
         */
        long varint(String field) throws QwpDecodeException {
            long value = 0;
            int shift = 0;
            while (p < limit) {
                byte b = Unsafe.getUnsafe().getByte(p++);
                if (shift == 63 && (b & 0x7E) != 0) {
                    throw new QwpDecodeException(frame + ' ' + field + " varint overflow");
                }
                value |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return value;
                }
                shift += 7;
                if (shift > 63) {
                    throw new QwpDecodeException(frame + ' ' + field + " varint overflow");
                }
            }
            throw new QwpDecodeException(frame + " frame truncated mid " + field + " varint");
        }
    }
}
