/*+*****************************************************************************
 * Copyright (c) 2014-2019 Appsicle
 * Copyright (c) 2019-2026 QuestDB
 * Licensed under the Apache License, Version 2.0
 ******************************************************************************/
package io.questdb.client.cutlass.qwp.client.sf.cursor;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaResponse;
import io.questdb.client.std.Chars;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.questdb.client.LineSenderSchemaException.Reason.ACCESS_DENIED;
import static io.questdb.client.LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE;
import static io.questdb.client.LineSenderSchemaException.Reason.UNSUPPORTED_FEATURE;

final class QwpSchemaCoordinator {
    // Returns a cached entry, else asks the server.
    private static final int LOOKUP_CACHED = 0;
    // Evicts the cached entry, then asks the server.
    private static final int LOOKUP_REFRESH = 1;
    // Asks the server and keeps the cached entry unless the answer replaces it
    // or denies access.
    private static final int LOOKUP_REVALIDATE = 2;
    // Bounded by the tables this sender writes, like its per-table buffers,
    // each far heavier than an entry, so it needs no eviction.
    private final HashMap<String, QwpSchemaResponse> cache = new HashMap<>();
    // Ends the I/O loop's idle wait; see resolve().
    private final Runnable ioWakeup;
    private volatile boolean closed;
    private volatile boolean hasPendingRequest;
    private boolean isAbandonOnDisconnectByDefault;
    private boolean isWireUp;
    private long nextRequestId = 1;
    private Request request;

    QwpSchemaCoordinator(Runnable ioWakeup) {
        this.ioWakeup = ioWakeup;
    }

    QwpSchemaResponse resolve(CharSequence tableName, long timeoutMillis, boolean refresh) {
        return resolve(tableName, timeoutMillis, refresh ? LOOKUP_REFRESH : LOOKUP_CACHED, false);
    }

    /**
     * Asks the server for the table's schema even when the cache holds it. A
     * failed lookup leaves the cached entry in place, except that a denial
     * evicts it, as for any lookup. When {@code isAbandonOnDisconnect} is true,
     * the lookup fails immediately on disconnect even when the connection's
     * default policy rides reconnects.
     */
    QwpSchemaResponse revalidate(CharSequence tableName, long timeoutMillis, boolean isAbandonOnDisconnect) {
        return resolve(tableName, timeoutMillis, LOOKUP_REVALIDATE, isAbandonOnDisconnect);
    }

    private QwpSchemaResponse resolve(
            CharSequence tableName,
            long timeoutMillis,
            int lookup,
            boolean isAbandonOnDisconnect
    ) {
        final long startNanos = System.nanoTime();
        if (timeoutMillis < 0) {
            throw new IllegalArgumentException("timeoutMillis must be non-negative");
        }
        if (tableName == null || tableName.length() == 0
                || tableName.length() > QwpSchemaProtocol.MAX_NAME_UTF16_LENGTH) {
            throw new IllegalArgumentException("table name must contain 1 to "
                    + QwpSchemaProtocol.MAX_NAME_UTF16_LENGTH + " UTF-16 units");
        }
        final String key = normalize(tableName);
        final long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        synchronized (this) {
            if (closed) {
                throw failure(SCHEMA_UNAVAILABLE, key, "schema coordinator is closed");
            }
            if (lookup == LOOKUP_CACHED) {
                QwpSchemaResponse cached = cache.get(key);
                if (cached != null) {
                    return cached;
                }
            } else if (lookup == LOOKUP_REFRESH) {
                cache.remove(key);
            }
            if (!isWireUp && shouldAbandonOnDisconnect(isAbandonOnDisconnect, lookup == LOOKUP_REVALIDATE, key)) {
                throw failure(SCHEMA_UNAVAILABLE, key, "connection lost during schema lookup");
            }
            if (timeoutNanos - (System.nanoTime() - startNanos) <= 0) {
                throw failure(SCHEMA_UNAVAILABLE, key, "schema lookup timed out");
            }
            if (request != null) {
                throw failure(SCHEMA_UNAVAILABLE, key, "another schema lookup is already in progress");
            }
            Request own = new Request(key, tableName.toString(), startNanos, timeoutNanos,
                    lookup == LOOKUP_REVALIDATE, isAbandonOnDisconnect);
            request = own;
            hasPendingRequest = true;
            // The I/O loop blocks without a timeout when idle. It raises its parked
            // flag before it checks hasUnsentRequest(), so it either sees this
            // request or gets this wake. The wake ends only the idle wait, never a
            // reconnect backoff.
            ioWakeup.run();
            while (!own.done) {
                try {
                    await(own, key);
                } catch (LineSenderSchemaException e) {
                    if (request == own) {
                        request = null;
                        hasPendingRequest = false;
                        notifyAll();
                    }
                    throw e;
                }
            }
            if (own.error != null) {
                throw own.error;
            }
            return own.response;
        }
    }

    synchronized Request requestToSend(WebSocketClient client) {
        if (request == null || request.done || request.sentClient != null) {
            return null;
        }
        if (request.remainingNanos() <= 0) {
            complete(request, null, failure(SCHEMA_UNAVAILABLE, request.key, "schema lookup timed out"));
            return null;
        }
        // Every send attempt, first or after a reconnect, takes a fresh id, so a
        // reply to an earlier attempt can never match this one.
        if (request.id == 0) {
            if (nextRequestId <= 0 || nextRequestId == Long.MAX_VALUE) {
                complete(request, null, failure(UNSUPPORTED_FEATURE, request.key, "schema request id space is exhausted"));
                return null;
            }
            request.id = nextRequestId++;
            request.message = QwpSchemaProtocol.encodeDescribe(request.id, request.tableName);
        }
        request.sentClient = client;
        return request;
    }

    boolean hasPendingRequest() {
        return hasPendingRequest;
    }

    /**
     * Whether a request waits for the I/O thread to send it. A request already
     * on the wire does not count: its reply arrives as inbound bytes, which end
     * the I/O thread's idle wait on their own.
     */
    synchronized boolean hasUnsentRequest() {
        return request != null && !request.done && request.sentClient == null;
    }

    synchronized boolean isLiveResponse(WebSocketClient client, long requestId) {
        Request current = request;
        return current != null && !current.done && current.sentClient == client
                && current.id == requestId && current.remainingNanos() > 0;
    }

    synchronized void completeResponse(WebSocketClient client, QwpSchemaResponse response) {
        Request current = request;
        if (current == null || current.done || current.sentClient != client
                || current.id != response.getRequestId()) {
            return;
        }
        if (current.remainingNanos() <= 0) {
            complete(current, null, failure(SCHEMA_UNAVAILABLE, current.key, "schema lookup timed out"));
            return;
        }
        if (isCacheable(response.getResult())) {
            cache.put(current.key, response);
            complete(current, response, null);
            return;
        }
        // A revalidation keeps the entry it could not replace; access denial
        // still evicts it, so the row fails as it would on a cold lookup.
        if (!current.isRevalidation || response.getResult() == QwpSchemaProtocol.RESULT_DENIED) {
            cache.remove(current.key);
        }
        switch (response.getResult()) {
            case QwpSchemaProtocol.RESULT_DENIED:
                complete(current, null, failure(ACCESS_DENIED, current.key, "schema access denied"));
                return;
            case QwpSchemaProtocol.RESULT_UNAVAILABLE:
                complete(current, null, failure(SCHEMA_UNAVAILABLE, current.key, "schema is unavailable"));
                return;
            default:
                complete(current, null, failure(UNSUPPORTED_FEATURE, current.key, "unsupported schema result"));
        }
    }

    synchronized void fail(Request own, LineSenderSchemaException.Reason reason, String detail) {
        if (request == own && !own.done) {
            complete(own, null, failure(reason, own.key, detail));
        }
    }

    void applyFeedback(WebSocketResponse feedback) {
        if (feedback.isSchemaInvalidation()) {
            clearCache();
        }
        for (int i = 0, n = feedback.getSchemaUpdateCount(); i < n; i++) {
            QwpSchemaResponse schema = feedback.getSchemaUpdate(i);
            String key = normalize(feedback.getSchemaUpdateTableName(i));
            synchronized (this) {
                if (closed) {
                    return;
                }
                if (isCacheable(schema.getResult())) {
                    cache.put(key, schema);
                } else {
                    cache.remove(key);
                }
            }
        }
    }

    synchronized void setAbandonOnDisconnect(boolean abandon) {
        isAbandonOnDisconnectByDefault = abandon;
    }

    synchronized void connectionEstablished() {
        isWireUp = true;
    }

    /**
     * Records that {@code client} died. A cold lookup keeps its deadline for the
     * replacement connection when the default policy rides reconnects; a lookup
     * covered by the default abandon policy, {@code isAbandonOnDisconnect}, or a
     * revalidation that still has a cached fallback fails immediately so the
     * producer does not sit out its budget on a dead wire.
     */
    synchronized void connectionLost(WebSocketClient client) {
        isWireUp = false;
        if (request == null || request.done) {
            return;
        }
        if (shouldAbandonOnDisconnect(request.isAbandonOnDisconnect, request.isRevalidation, request.key)) {
            complete(request, null, failure(SCHEMA_UNAVAILABLE, request.key, "connection lost during schema lookup"));
            return;
        }
        if (request.sentClient == client) {
            // Keep the producer's request and deadline; only its wire attempt ended.
            // A fresh ID also rejects old replies delivered on the replacement connection.
            request.sentClient = null;
            request.id = 0;
        }
    }

    /**
     * Cache-only lookup: the schema this coordinator already holds for the table,
     * or {@code null}. Never sends a request and never waits.
     */
    synchronized QwpSchemaResponse peek(CharSequence tableName) {
        if (closed) {
            return null;
        }
        return cache.get(normalize(tableName));
    }

    synchronized boolean invalidResponse(WebSocketClient client, long requestId) {
        // Zero means the malformed header could not identify a request. For an
        // identifiable reply, cancellation must share the liveness check's lock.
        if (requestId != 0 && !isLiveResponse(client, requestId)) {
            return false;
        }
        if (request != null && (request.sentClient == null || request.sentClient == client)) {
            complete(request, null, failure(SCHEMA_UNAVAILABLE, request.key, "invalid schema control response"));
        }
        return true;
    }

    synchronized void exportCache(Map<String, QwpSchemaResponse> sink) {
        sink.putAll(cache);
    }

    /**
     * Seeds the cache with schemas another coordinator exported. ACK feedback on
     * the new connection refreshes any entry that went stale meanwhile.
     */
    synchronized void importCache(Map<String, QwpSchemaResponse> source) {
        if (!closed) {
            cache.putAll(source);
        }
    }

    synchronized void clearCache() {
        if (!closed) {
            cache.clear();
        }
    }

    synchronized void close() {
        // Keeps the cache: every read path checks closed first, and a
        // symbol-dictionary recycle exports the entries after close.
        closed = true;
        if (request != null) {
            complete(request, null, failure(SCHEMA_UNAVAILABLE, request.key, "schema coordinator is closed"));
        }
        notifyAll();
    }

    /**
     * Results that stay true until the table's schema version changes, which
     * the server then reports through ACK feedback. TOO_LARGE is a negative entry,
     * like MISSING: without it, AUTO would pay a DESCRIBE round trip every batch
     * for a table too wide to describe. DENIED and UNAVAILABLE may clear at any
     * time, so they are never cached.
     */
    private static boolean isCacheable(int result) {
        return result == QwpSchemaProtocol.RESULT_KNOWN
                || result == QwpSchemaProtocol.RESULT_MISSING
                || result == QwpSchemaProtocol.RESULT_TOO_LARGE;
    }

    private static LineSenderSchemaException failure(LineSenderSchemaException.Reason reason, String table, String detail) {
        return new LineSenderSchemaException(reason, table, null, "schema lookup failed [reason=" + reason
                + ", table=" + table + ", detail=" + detail + ']');
    }

    /**
     * Lower-cases a table name into a cache key. A String that is already lower
     * case is its own key, so the sender's pre-computed
     * {@code QwpTableBuffer.getSchemaKey()} costs no allocation on a cache hit.
     */
    private static String normalize(CharSequence tableName) {
        if (tableName instanceof String) {
            String name = (String) tableName;
            for (int i = 0, n = name.length(); i < n; i++) {
                char c = name.charAt(i);
                if (Character.toLowerCase(c) != c) {
                    return Chars.toLowerCase(name);
                }
            }
            return name;
        }
        return Chars.toLowerCase(tableName);
    }

    private void await(Request request, String key) {
        long remaining = request.remainingNanos();
        if (remaining <= 0) {
            throw failure(SCHEMA_UNAVAILABLE, key, "schema lookup timed out");
        }
        try {
            long millis = remaining / 1_000_000L;
            int nanos = (int) (remaining % 1_000_000L);
            wait(millis, nanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failure(SCHEMA_UNAVAILABLE, key, "schema lookup was interrupted");
        }
    }

    private void complete(Request own, QwpSchemaResponse response, LineSenderSchemaException error) {
        own.response = response;
        own.error = error;
        own.done = true;
        if (request == own) {
            request = null;
            hasPendingRequest = false;
        }
        notifyAll();
    }

    private boolean shouldAbandonOnDisconnect(boolean isAbandonOnDisconnect, boolean isRevalidation, String key) {
        return isAbandonOnDisconnectByDefault
                || isAbandonOnDisconnect
                || (isRevalidation && cache.containsKey(key));
    }


    static final class Request {
        final boolean isAbandonOnDisconnect;
        final boolean isRevalidation;
        final long startNanos;
        final long timeoutNanos;
        long id;
        final String key;
        final String tableName;
        byte[] message;
        boolean done;
        LineSenderSchemaException error;
        QwpSchemaResponse response;
        WebSocketClient sentClient;

        Request(
                String key,
                String tableName,
                long startNanos,
                long timeoutNanos,
                boolean isRevalidation,
                boolean isAbandonOnDisconnect
        ) {
            this.isAbandonOnDisconnect = isAbandonOnDisconnect;
            this.isRevalidation = isRevalidation;
            this.key = key;
            this.tableName = tableName;
            this.startNanos = startNanos;
            this.timeoutNanos = timeoutNanos;
        }

        long remainingNanos() {
            return timeoutNanos - (System.nanoTime() - startNanos);
        }
    }
}
