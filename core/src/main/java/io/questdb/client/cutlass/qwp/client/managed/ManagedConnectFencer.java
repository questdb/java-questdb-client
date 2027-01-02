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

package io.questdb.client.cutlass.qwp.client.managed;

import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Coordinates fresh discovery gating and immediate cancellation of stale in-flight QWP write
 * connect attempts across concurrent lookups and watch updates ({@code D-35}, {@code D-36},
 * {@code delayed_lookup}, {@code quorum_lost_reconnect}).
 *
 * <p>Invariants:
 * <ul>
 *   <li>Only {@link #beginConnect(ManagedDiscoveryClient.LookupResult)} consuming a fresh
 *       {@link ManagedDiscoveryClient.LookupResult.Outcome#OK} result with an
 *       {@link PrimaryProjection.Kind#ACTIVE} primary can authorize write dialing.</li>
 *   <li>Lookups of concurrent connects can arrive out of order. An older one still authorizes dialing
 *       while its primary binding is the one active at the high-water cursor.</li>
 *   <li>Observing a watch snapshot NEVER authorizes write dialing — it only advances the
 *       high-water cursor and cancels any older in-flight connect whose binding was withdrawn or
 *       superseded.</li>
 *   <li>{@code UNAVAILABLE} NEVER falls back to a cached route.</li>
 *   <li>An already-established healthy write socket is NOT closed solely by discovery
 *       unavailability ({@code quorum_lost_live}).</li>
 * </ul>
 */
public final class ManagedConnectFencer {

    private final List<ConnectAttempt> inFlight = new ArrayList<ConnectAttempt>();
    private final Object lock = new Object();
    private ManagedCursor highWater;
    private DiscoverySnapshot highWaterSnapshot;
    private long nextAttemptId = 1L;

    /**
     * Authorizes a new QWP write connect/reconnect attempt ONLY from a fresh lookup result.
     *
     * @throws QwpManagedDiscoveryUnavailableException if the lookup is unavailable, no-active,
     *                                                 refused, or superseded by a newer observation
     *                                                 that does not name the same primary binding
     */
    public ConnectAttempt beginConnect(ManagedDiscoveryClient.LookupResult lookup) {
        if (lookup == null) {
            throw new QwpManagedDiscoveryUnavailableException(
                    QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED,
                    "authority_unavailable",
                    "managed discovery lookup returned null"
            );
        }
        List<ConnectAttempt> toCancel = null;
        ConnectAttempt attempt = null;
        RuntimeException toThrow = null;

        synchronized (lock) {
            switch (lookup.outcome()) {
                case UNAVAILABLE:
                    toThrow = lookupUnavailable(lookup);
                    break;
                case REFUSED:
                    toThrow = lookupRefused(lookup);
                    break;
                case OK: {
                    ManagedCursor cursor = lookup.cursor();
                    DiscoverySnapshot incoming = lookup.snapshot();
                    PrimaryProjection primary = incoming.primary();

                    if (primary.kind() == PrimaryProjection.Kind.ACTIVE) {
                        ManagedBinding binding = primary.binding();
                        if (highWater == null) {
                            highWater = cursor;
                            highWaterSnapshot = incoming;
                        } else {
                            try {
                                ManagedCursor.Relation rel = highWater.validateProgressionTo(cursor);
                                if (rel == ManagedCursor.Relation.NEWER) {
                                    highWater = cursor;
                                    highWaterSnapshot = incoming;
                                    toCancel = collectSupersededLocked(cursor, primary);
                                } else if (highWaterSnapshot != null
                                        && !highWaterSnapshot.sameCanonicalTopology(incoming)) {
                                    toCancel = collectAllLocked();
                                    toThrow = new ManagedProtocolException(
                                            ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                                            "conflicting projection at duplicate cursor index "
                                                    + Long.toUnsignedString(cursor.index())
                                    );
                                    break;
                                }
                            } catch (ManagedProtocolException e) {
                                if (e.getKind() != ManagedProtocolException.Kind.INDEX_REGRESSION) {
                                    toCancel = collectAllLocked();
                                    toThrow = e;
                                    break;
                                }
                                try {
                                    verifyHistoricalPrefix(cursor, highWater);
                                } catch (ManagedProtocolException fork) {
                                    toCancel = collectAllLocked();
                                    toThrow = fork;
                                    break;
                                }
                                // The cursor advances with every commit, the primary binding only when another one is published.
                                if (highWaterSnapshot == null || !primary.equals(highWaterSnapshot.primary())) {
                                    toThrow = new QwpManagedDiscoveryUnavailableException(
                                            QwpManagedDiscoveryUnavailableException.Reason.SUPERSEDED_BY_NEWER_OBSERVATION,
                                            "superseded",
                                            "delayed active lookup at index " + Long.toUnsignedString(cursor.index())
                                                    + " superseded by high-water index " + Long.toUnsignedString(highWater.index())
                                    );
                                    break;
                                }
                            }
                        }
                        long id = nextAttemptId++;
                        attempt = new ConnectAttempt(id, cursor, binding);
                        inFlight.add(attempt);
                    } else {
                        // NO_ACTIVE or BINDING_REFUSED
                        if (highWater == null) {
                            highWater = cursor;
                            highWaterSnapshot = incoming;
                            toCancel = collectSupersededLocked(cursor, primary);
                        } else {
                            try {
                                ManagedCursor.Relation rel = highWater.validateProgressionTo(cursor);
                                if (rel == ManagedCursor.Relation.NEWER) {
                                    highWater = cursor;
                                    highWaterSnapshot = incoming;
                                    toCancel = collectSupersededLocked(cursor, primary);
                                } else if (highWaterSnapshot != null
                                        && !highWaterSnapshot.sameCanonicalTopology(incoming)) {
                                    toCancel = collectAllLocked();
                                    toThrow = new ManagedProtocolException(
                                            ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                                            "conflicting projection at duplicate cursor index "
                                                    + Long.toUnsignedString(cursor.index())
                                    );
                                    break;
                                }
                            } catch (ManagedProtocolException e) {
                                if (e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                                        || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                                        && cursor.databaseId() == null
                                        && Long.compareUnsigned(cursor.index(), highWater.index()) < 0)) {
                                    try {
                                        verifyHistoricalPrefix(cursor, highWater);
                                    } catch (ManagedProtocolException fork) {
                                        toCancel = collectAllLocked();
                                        toThrow = fork;
                                        break;
                                    }
                                } else {
                                    toCancel = collectAllLocked();
                                    toThrow = e;
                                    break;
                                }
                            }
                        }
                        if (primary.kind() == PrimaryProjection.Kind.BINDING_REFUSED) {
                            String reason = primary.reason();
                            toThrow = new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                                    reason,
                                    "managed discovery binding refused (" + reason + ')'
                            );
                        } else {
                            toThrow = new QwpManagedDiscoveryUnavailableException(
                                    QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY,
                                    primary.reason(),
                                    "no active primary published (" + primary.reason() + ')'
                            );
                        }
                    }
                    break;
                }
                default:
                    throw new IllegalStateException("unexpected lookup outcome: " + lookup.outcome());
            }
        }

        // Invoke cancel callbacks outside the lock to prevent lock-order inversions.
        cancelAll(toCancel);

        if (toThrow != null) {
            throw toThrow;
        }
        return attempt;
    }

    /**
     * Releases tracking state for a completed or aborted connect attempt.
     */
    public void finishAttempt(ConnectAttempt attempt) {
        if (attempt == null) {
            return;
        }
        synchronized (lock) {
            inFlight.remove(attempt);
        }
    }

    public ManagedCursor highWaterCursor() {
        synchronized (lock) {
            return highWater;
        }
    }

    /**
     * Observes a committed watch/snapshot projection, advancing {@code highWater} and cancelling
     * any older in-flight connect attempts whose binding was withdrawn or superseded.
     *
     * @return {@code true} if {@code cursor} advanced {@code highWater}; {@code false} if duplicate or older
     */
    public boolean observeProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (cursor == null || snapshot == null) {
            throw new IllegalArgumentException("cursor and snapshot cannot be null");
        }
        PrimaryProjection primary = snapshot.primary();
        List<ConnectAttempt> toCancel = null;
        ManagedProtocolException toThrow = null;
        boolean advanced = false;
        synchronized (lock) {
            if (highWater != null) {
                try {
                    ManagedCursor.Relation rel = highWater.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE) {
                        if (highWaterSnapshot != null
                                && !highWaterSnapshot.sameCanonicalTopology(snapshot)) {
                            toCancel = collectAllLocked();
                            toThrow = new ManagedProtocolException(
                                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                                    "conflicting watch projection at duplicate cursor index "
                                            + Long.toUnsignedString(cursor.index())
                            );
                        }
                    } else {
                        highWater = cursor;
                        highWaterSnapshot = snapshot;
                        toCancel = collectSupersededLocked(cursor, primary);
                        advanced = true;
                    }
                } catch (ManagedProtocolException e) {
                    if (e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && primary.kind() != PrimaryProjection.Kind.ACTIVE
                            && Long.compareUnsigned(cursor.index(), highWater.index()) < 0)) {
                        try {
                            verifyHistoricalPrefix(cursor, highWater);
                        } catch (ManagedProtocolException fork) {
                            toCancel = collectAllLocked();
                            toThrow = fork;
                        }
                    } else {
                        toCancel = collectAllLocked();
                        toThrow = e;
                    }
                }
            } else {
                highWater = cursor;
                highWaterSnapshot = snapshot;
                toCancel = collectSupersededLocked(cursor, primary);
                advanced = true;
            }
        }
        cancelAll(toCancel);
        if (toThrow != null) {
            throw toThrow;
        }
        return advanced;
    }

    private static void cancelAll(List<ConnectAttempt> attempts) {
        if (attempts == null) {
            return;
        }
        for (int i = 0, n = attempts.size(); i < n; i++) {
            attempts.get(i).cancel();
        }
    }

    private static QwpManagedDiscoveryUnavailableException lookupRefused(ManagedDiscoveryClient.LookupResult lookup) {
        String detail = lookup.failure();
        if (detail == null && !lookup.reason().equals(lookup.errorCode())) {
            detail = lookup.reason();
        }
        return new QwpManagedDiscoveryUnavailableException(
                QwpManagedDiscoveryUnavailableException.Reason.REFUSED,
                lookup.errorCode(),
                "managed discovery refused (" + lookup.errorCode() + ')' + (detail != null ? ": " + detail : ""),
                lookup.failureCause()
        );
    }

    private static QwpManagedDiscoveryUnavailableException lookupUnavailable(ManagedDiscoveryClient.LookupResult lookup) {
        String failure = lookup.failure();
        String message;
        if (lookup.isQuorumUnavailable()) {
            message = "managed discovery failed: no listed coordinator can name the primary (is the cluster initialized"
                    + " with a policy, its quorum up and its leader listed?)";
        } else if (failure != null) {
            message = "managed discovery failed";
        } else {
            message = "managed discovery unavailable (" + lookup.reason() + ')';
        }
        return new QwpManagedDiscoveryUnavailableException(
                lookup.isQuorumUnavailable()
                        ? QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE
                        : QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED,
                lookup.reason(),
                message + (failure != null ? ": " + failure : "") + "; refusing cached fallback",
                lookup.failureCause()
        );
    }

    private static void verifyHistoricalPrefix(ManagedCursor older, ManagedCursor newer) {
        ManagedCursor.Relation reverse = older.validateProgressionTo(newer);
        if (reverse != ManagedCursor.Relation.NEWER) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                    "lower-index cursor is not a strict historical prefix of high-water cursor"
            );
        }
    }

    private List<ConnectAttempt> collectAllLocked() {
        if (inFlight.isEmpty()) {
            return null;
        }
        List<ConnectAttempt> all = new ArrayList<ConnectAttempt>(inFlight);
        inFlight.clear();
        return all;
    }

    private List<ConnectAttempt> collectSupersededLocked(
            ManagedCursor newCursor,
            PrimaryProjection primary
    ) {
        if (inFlight.isEmpty()) {
            return null;
        }
        List<ConnectAttempt> toCancel = null;
        Iterator<ConnectAttempt> it = inFlight.iterator();
        while (it.hasNext()) {
            ConnectAttempt entry = it.next();
            boolean older = entry.cursor.isStrictlyOlderThan(newCursor);
            if (!older) {
                continue;
            }
            boolean invalidated;
            if (primary.kind() == PrimaryProjection.Kind.ACTIVE) {
                invalidated = !entry.binding.equals(primary.binding());
            } else {
                invalidated = true;
            }
            if (invalidated) {
                it.remove();
                if (toCancel == null) {
                    toCancel = new ArrayList<ConnectAttempt>(2);
                }
                toCancel.add(entry);
            }
        }
        return toCancel;
    }

    /**
     * One in-flight managed QWP connect attempt authorized by a fresh discovery lookup.
     */
    public static final class ConnectAttempt {
        private final long attemptId;
        private final ManagedBinding binding;
        private final AtomicReference<Runnable> cancelCallback = new AtomicReference<Runnable>();
        private final AtomicBoolean cancelled = new AtomicBoolean(false);
        private final ManagedCursor cursor;

        private ConnectAttempt(long attemptId, ManagedCursor cursor, ManagedBinding binding) {
            this.attemptId = attemptId;
            this.cursor = cursor;
            this.binding = binding;
        }

        public long attemptId() {
            return attemptId;
        }

        public ManagedBinding binding() {
            return binding;
        }

        public void cancel() {
            if (cancelled.compareAndSet(false, true)) {
                Runnable cb = cancelCallback.getAndSet(null);
                if (cb != null) {
                    try {
                        cb.run();
                    } catch (Throwable ignored) {
                        // Best-effort abort of in-flight socket traffic.
                    }
                }
            }
        }

        public void clearCancelCallback() {
            cancelCallback.set(null);
        }

        public ManagedCursor cursor() {
            return cursor;
        }

        public boolean isCancelled() {
            return cancelled.get();
        }

        public void registerCancelCallback(Runnable callback) {
            cancelCallback.set(callback);
            if (cancelled.get()) {
                Runnable cb = cancelCallback.getAndSet(null);
                if (cb != null) {
                    try {
                        cb.run();
                    } catch (Throwable ignored) {
                        // Best-effort abort.
                    }
                }
            }
        }
    }
}
