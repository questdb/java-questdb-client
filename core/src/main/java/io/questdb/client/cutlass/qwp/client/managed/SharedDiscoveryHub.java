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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Shared coordinator discovery lifecycle owner for {@code QuestDBImpl}
 * ({@code docs/qwp-topology-discovery-design.md} §7.4).
 *
 * <p>Owns ONE underlying {@link ManagedDiscoveryClient} and ONE shared
 * {@link ManagedDiscoveryClient.WatchHandle}, consuming only a single watch slot on the
 * coordinator regardless of {@code sender_pool_max + query_pool_max}.
 *
 * <p>{@link #sharedClient()} exposes a non-owning {@link ManagedDiscoveryClient} view injected
 * into both {@code SenderPool} and {@code QueryClientPool}:
 * <ul>
 *   <li>{@code lookupFresh(timeoutMs)} delegates directly to the underlying client (preserving
 *       strict {@code D-36} write freshness) and atomically updates the cached latest watch view.</li>
 *   <li>{@code watch(...)} registers a lightweight in-process fan-out listener without opening
 *       additional WebSocket watch streams to the coordinator, delivering strictly serialized,
 *       non-torn, monotonic {@code (cursor, snapshot)} projections and replaying active staleness
 *       to late-attaching subscribers.</li>
 *   <li>{@code close()} on the shared view is a no-op; {@link #close()} on this hub tears down
 *       the shared watch handle and underlying client after both pools have closed.</li>
 * </ul>
 */
public final class SharedDiscoveryHub implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(SharedDiscoveryHub.class);

    private final ManagedDiscoveryClient delegate;
    private final boolean ownsDelegate;
    private final ManagedDiscoveryClient sharedView;
    private final Object stateLock = new Object();
    private final List<SubscriberEntry> subscribers = new ArrayList<SubscriberEntry>();
    private final ManagedDiscoveryClient.WatchHandle underlyingWatch;
    private volatile boolean closed;
    private PublishedState lastWatchFannedState;
    private PublishedState latestState;
    private boolean plannedUpgradeActive;
    private long staleSinceNanos;
    private boolean viewStale;

    public SharedDiscoveryHub(DiscoveryConnectConfig connectConfig) {
        this(
                new CoordinatorDiscoveryClient(CoordinatorDiscoveryConfig.fromConnectString(connectConfig, null, null)),
                true
        );
    }

    public SharedDiscoveryHub(ManagedDiscoveryClient delegate, boolean ownsDelegate) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate discovery client cannot be null");
        }
        this.delegate = delegate;
        this.ownsDelegate = ownsDelegate;
        this.sharedView = new SharedClientView();

        ManagedDiscoveryClient.WatchHandle startedWatch = null;
        try {
            startedWatch = delegate.watch(null, new HubWatchListener());
        } catch (Throwable e) {
            if (ownsDelegate) {
                try {
                    delegate.close();
                } catch (Throwable ignored) {
                    // Best-effort cleanup on constructor failure.
                }
            }
            throw e;
        }
        this.underlyingWatch = startedWatch;
    }

    @Override
    public void close() {
        synchronized (stateLock) {
            if (closed) {
                return;
            }
            closed = true;
            for (int i = 0, n = subscribers.size(); i < n; i++) {
                subscribers.get(i).removed = true;
            }
            subscribers.clear();
            latestState = null;
            lastWatchFannedState = null;
            plannedUpgradeActive = false;
            viewStale = false;
        }
        try {
            if (underlyingWatch != null) {
                underlyingWatch.close();
            }
        } catch (Throwable ignored) {
            // Best-effort teardown.
        }
        if (ownsDelegate) {
            try {
                delegate.close();
            } catch (Throwable ignored) {
                // Best-effort teardown.
            }
        }
    }

    public ManagedDiscoveryClient sharedClient() {
        return sharedView;
    }

    public ManagedDiscoveryClient underlyingClient() {
        return delegate;
    }

    private static void logPlannedUpgradeTransition(int transition) {
        if (transition > 0) {
            LOG.info(
                    "shared discovery hub observed planned primary upgrade in progress (reason={}); keeping watch and subscribers active",
                    PrimaryProjection.REASON_PLANNED_UPGRADE
            );
        } else if (transition < 0) {
            LOG.info("shared discovery hub observed active primary restored after planned upgrade");
        }
    }

    private int updatePlannedUpgradeTransitionLocked(DiscoverySnapshot snapshot) {
        boolean nowPlanned = snapshot.isPlannedUpgrade();
        if (nowPlanned && !plannedUpgradeActive) {
            plannedUpgradeActive = true;
            return 1;
        }
        if (!nowPlanned && plannedUpgradeActive) {
            plannedUpgradeActive = false;
            return snapshot.primary().isActive() ? -1 : 0;
        }
        return 0;
    }

    private static boolean isBenignOlderCursor(ManagedCursor older, ManagedCursor newer) {
        try {
            return older.validateProgressionTo(newer) == ManagedCursor.Relation.NEWER;
        } catch (ManagedProtocolException e) {
            return false;
        }
    }

    private UpdateOutcome advanceWatchFannedLocked(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (lastWatchFannedState != null) {
            ManagedCursor currentCursor = lastWatchFannedState.cursor;
            try {
                ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
                if (rel == ManagedCursor.Relation.DUPLICATE) {
                    if (lastWatchFannedState.snapshot.sameCanonicalTopology(snapshot)) {
                        return UpdateOutcome.DUPLICATE_SAME;
                    }
                    return UpdateOutcome.HISTORY_FORK;
                }
            } catch (ManagedProtocolException e) {
                if ((e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                        || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                        && cursor.databaseId() == null
                        && Long.compareUnsigned(cursor.index(), currentCursor.index()) < 0))
                        && isBenignOlderCursor(cursor, currentCursor)) {
                    return UpdateOutcome.STALE_IGNORED;
                }
                return UpdateOutcome.HISTORY_FORK;
            }
        }
        lastWatchFannedState = new PublishedState(cursor, snapshot);
        return UpdateOutcome.UPDATED;
    }

    private UpdateOutcome recordLatestLocked(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (latestState != null) {
            ManagedCursor currentCursor = latestState.cursor;
            try {
                ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
                if (rel == ManagedCursor.Relation.DUPLICATE) {
                    if (latestState.snapshot.sameCanonicalTopology(snapshot)) {
                        return UpdateOutcome.DUPLICATE_SAME;
                    }
                    // Conflicting canonical topology at duplicate cursor: do not overwrite cache,
                    // let downstream subscribers/fencers handle the history fork.
                    return UpdateOutcome.HISTORY_FORK;
                }
            } catch (ManagedProtocolException e) {
                if ((e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                        || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                        && cursor.databaseId() == null
                        && Long.compareUnsigned(cursor.index(), currentCursor.index()) < 0))
                        && isBenignOlderCursor(cursor, currentCursor)) {
                    return UpdateOutcome.STALE_IGNORED;
                }
                // Genuine history fork (term regression, leader conflict, authority/db mismatch):
                // do not overwrite cache; forward to downstream subscribers/fencers.
                return UpdateOutcome.HISTORY_FORK;
            }
        }
        latestState = new PublishedState(cursor, snapshot);
        return UpdateOutcome.UPDATED;
    }

    private enum UpdateOutcome {
        UPDATED,
        DUPLICATE_SAME,
        STALE_IGNORED,
        HISTORY_FORK
    }

    private static final class PublishedState {
        final ManagedCursor cursor;
        final DiscoverySnapshot snapshot;

        private PublishedState(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            this.cursor = cursor;
            this.snapshot = snapshot;
        }
    }

    private final class HubWatchListener implements ManagedDiscoveryClient.WatchListener {
        @Override
        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            if (cursor == null || snapshot == null) {
                return;
            }
            final SubscriberEntry[] targets;
            final boolean isHistoryFork;
            final boolean allowDuplicateOnStaleRecovery;
            int plannedUpgradeLogTransition = 0; // +1 entered, -1 restored active
            synchronized (stateLock) {
                if (closed) {
                    return;
                }
                UpdateOutcome latestOutcome = recordLatestLocked(cursor, snapshot);
                if (latestOutcome == UpdateOutcome.UPDATED) {
                    plannedUpgradeLogTransition = updatePlannedUpgradeTransitionLocked(snapshot);
                }
                if (latestOutcome == UpdateOutcome.HISTORY_FORK) {
                    isHistoryFork = true;
                    allowDuplicateOnStaleRecovery = false;
                    targets = subscribers.toArray(new SubscriberEntry[subscribers.size()]);
                } else {
                    // Track watch fan-out progression independently from latestState (which
                    // lookupFresh() can advance without fanning out) so watch deliveries that
                    // catch up to or pass through a lookupFresh()-observed cursor still reach
                    // all existing subscribers.
                    UpdateOutcome watchOutcome = advanceWatchFannedLocked(cursor, snapshot);
                    if (watchOutcome == UpdateOutcome.STALE_IGNORED
                            || (watchOutcome == UpdateOutcome.DUPLICATE_SAME
                            && latestOutcome == UpdateOutcome.STALE_IGNORED)) {
                        return;
                    }
                    boolean wasStale = viewStale;
                    // Only clear hub-level viewStale once the watch has caught up to (or passed)
                    // latestState; an intermediate catch-up cursor (C2 < C3 where latestState=C3)
                    // still fans out to lagging subscribers while keeping viewStale until C3 arrives.
                    if (latestOutcome == UpdateOutcome.UPDATED || latestOutcome == UpdateOutcome.DUPLICATE_SAME) {
                        viewStale = false;
                    }
                    // Only fan out a duplicate-same watch projection when it transitions the hub back
                    // from stale -> fresh so downstream health trackers recover discoveryDegraded.
                    if (watchOutcome == UpdateOutcome.DUPLICATE_SAME && !wasStale) {
                        return;
                    }
                    isHistoryFork = watchOutcome == UpdateOutcome.HISTORY_FORK;
                    // Any non-fork watch projection may recover a subscriber whose lastDeliveredCursor
                    // or afterCursor already matches this cursor and whose lastDeliveredStale is true;
                    // non-stale subscribers still suppress duplicates in deliverProjectionLocked().
                    allowDuplicateOnStaleRecovery = !isHistoryFork;
                    targets = subscribers.toArray(new SubscriberEntry[subscribers.size()]);
                }
            }
            logPlannedUpgradeTransition(plannedUpgradeLogTransition);
            for (int i = 0; i < targets.length; i++) {
                targets[i].deliverProjection(cursor, snapshot, isHistoryFork, allowDuplicateOnStaleRecovery);
            }
        }

        @Override
        public void onResnapshotRequired(String reason) {
            final SubscriberEntry[] targets;
            synchronized (stateLock) {
                if (closed) {
                    return;
                }
                targets = subscribers.toArray(new SubscriberEntry[subscribers.size()]);
            }
            for (int i = 0; i < targets.length; i++) {
                targets[i].deliverResnapshotRequired(reason);
            }
        }

        @Override
        public void onViewStale(long silenceMillis) {
            final SubscriberEntry[] targets;
            synchronized (stateLock) {
                if (closed) {
                    return;
                }
                viewStale = true;
                staleSinceNanos = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(Math.max(0L, silenceMillis));
                targets = subscribers.toArray(new SubscriberEntry[subscribers.size()]);
            }
            for (int i = 0; i < targets.length; i++) {
                targets[i].deliverViewStale(silenceMillis);
            }
        }
    }

    private final class SharedClientView implements ManagedDiscoveryClient {
        @Override
        public void abortInFlightLookup(Thread thread) {
            delegate.abortInFlightLookup(thread);
        }

        @Override
        public void close() {
            // Non-owning shared view: lifecycle is owned by SharedDiscoveryHub / QuestDBImpl.
        }

        @Override
        public LookupResult lookupFresh(long timeoutMs) {
            if (closed) {
                return LookupResult.unavailable("client_closed");
            }
            LookupResult result = delegate.lookupFresh(timeoutMs);
            int plannedUpgradeLogTransition = 0;
            if (result != null && result.isOk()) {
                synchronized (stateLock) {
                    if (!closed) {
                        UpdateOutcome outcome = recordLatestLocked(result.cursor(), result.snapshot());
                        if (outcome == UpdateOutcome.UPDATED) {
                            plannedUpgradeLogTransition = updatePlannedUpgradeTransitionLocked(result.snapshot());
                        }
                    }
                }
            }
            logPlannedUpgradeTransition(plannedUpgradeLogTransition);
            return result;
        }

        @Override
        public String resolvedIdentity() {
            return delegate.resolvedIdentity();
        }

        @Override
        public WatchHandle watch(ManagedCursor afterCursor, WatchListener listener) {
            return watch(afterCursor, listener, 0L);
        }

        @Override
        public WatchHandle watch(ManagedCursor afterCursor, final WatchListener listener, long attachDelayMillis) {
            if (listener == null) {
                throw new IllegalArgumentException("listener cannot be null");
            }
            final SubscriberEntry entry = new SubscriberEntry(afterCursor, listener);
            // Hold entry.deliveryLock across registration + initial replay (never nested inside
            // stateLock anywhere else, so lock order is strictly entry.deliveryLock -> stateLock).
            // This prevents concurrent HubWatchListener callbacks from overtaking initial replay
            // and inverting fresh/stale state on the subscriber.
            synchronized (entry.deliveryLock) {
                final PublishedState initialSnapshot;
                final boolean initialStale;
                final long initialStaleMillis;
                synchronized (stateLock) {
                    if (closed) {
                        throw new IllegalStateException("SharedDiscoveryHub is closed");
                    }
                    subscribers.add(entry);
                    initialSnapshot = latestState;
                    initialStale = viewStale;
                    if (initialStale) {
                        long elapsedNanos = System.nanoTime() - staleSinceNanos;
                        initialStaleMillis = elapsedNanos <= 0L ? 0L : TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
                    } else {
                        initialStaleMillis = 0L;
                    }
                }
                if (initialSnapshot != null) {
                    entry.deliverProjectionLocked(initialSnapshot.cursor, initialSnapshot.snapshot, false, false);
                }
                if (initialStale) {
                    entry.deliverViewStaleLocked(initialStaleMillis);
                }
            }
            return new WatchHandle() {
                private final AtomicBoolean handleClosed = new AtomicBoolean(false);

                @Override
                public void close() {
                    if (handleClosed.compareAndSet(false, true)) {
                        entry.removed = true;
                        synchronized (stateLock) {
                            subscribers.remove(entry);
                        }
                    }
                }

                @Override
                public boolean isViewStale() {
                    return underlyingWatch != null && underlyingWatch.isViewStale();
                }
            };
        }
    }

    private final class SubscriberEntry {
        private final ManagedCursor afterCursor;
        private final Object deliveryLock = new Object();
        private final ManagedDiscoveryClient.WatchListener listener;
        private ManagedCursor lastDeliveredCursor;
        private DiscoverySnapshot lastDeliveredSnapshot;
        private boolean lastDeliveredStale;
        private volatile boolean removed;

        private SubscriberEntry(ManagedCursor afterCursor, ManagedDiscoveryClient.WatchListener listener) {
            this.afterCursor = afterCursor;
            this.listener = listener;
        }

        private void deliverProjection(
                ManagedCursor cursor,
                DiscoverySnapshot snapshot,
                boolean isHistoryFork,
                boolean allowDuplicateOnStaleRecovery
        ) {
            synchronized (deliveryLock) {
                deliverProjectionLocked(cursor, snapshot, isHistoryFork, allowDuplicateOnStaleRecovery);
            }
        }

        private void deliverProjectionLocked(
                ManagedCursor cursor,
                DiscoverySnapshot snapshot,
                boolean isHistoryFork,
                boolean allowDuplicateOnStaleRecovery
        ) {
            if (closed || removed) {
                return;
            }
            if (!isHistoryFork && afterCursor != null) {
                try {
                    ManagedCursor.Relation rel = afterCursor.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE) {
                        if (!(allowDuplicateOnStaleRecovery && lastDeliveredStale)) {
                            return;
                        }
                    }
                } catch (ManagedProtocolException e) {
                    if ((e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && Long.compareUnsigned(cursor.index(), afterCursor.index()) < 0))
                            && isBenignOlderCursor(cursor, afterCursor)) {
                        return;
                    }
                    // Genuine history fork relative to afterCursor: forward to subscriber/fencer.
                    isHistoryFork = true;
                }
            }
            if (!isHistoryFork && lastDeliveredCursor != null) {
                try {
                    ManagedCursor.Relation rel = lastDeliveredCursor.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE) {
                        if (lastDeliveredSnapshot != null && !lastDeliveredSnapshot.sameCanonicalTopology(snapshot)) {
                            // Conflicting canonical topology at duplicate cursor: forward as fork
                            // without overwriting lastDeliveredCursor/Snapshot/Stale.
                            isHistoryFork = true;
                        } else if (!(allowDuplicateOnStaleRecovery && lastDeliveredStale)) {
                            return;
                        }
                    }
                } catch (ManagedProtocolException e) {
                    if ((e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && Long.compareUnsigned(cursor.index(), lastDeliveredCursor.index()) < 0))
                            && isBenignOlderCursor(cursor, lastDeliveredCursor)) {
                        return;
                    }
                    // Genuine history fork: forward to subscriber/fencer without overwriting cached baseline.
                    isHistoryFork = true;
                }
            }
            if (!isHistoryFork) {
                lastDeliveredCursor = cursor;
                lastDeliveredSnapshot = snapshot;
                lastDeliveredStale = false;
            }
            try {
                listener.onProjection(cursor, snapshot);
            } catch (Throwable t) {
                LOG.warn("shared discovery subscriber onProjection failed: {}", t.getMessage());
            }
        }

        private void deliverResnapshotRequired(String reason) {
            synchronized (deliveryLock) {
                if (closed || removed) {
                    return;
                }
                try {
                    listener.onResnapshotRequired(reason);
                } catch (Throwable t) {
                    LOG.warn("shared discovery subscriber onResnapshotRequired failed: {}", t.getMessage());
                }
            }
        }

        private void deliverViewStale(long silenceMillis) {
            synchronized (deliveryLock) {
                deliverViewStaleLocked(silenceMillis);
            }
        }

        private void deliverViewStaleLocked(long silenceMillis) {
            if (closed || removed) {
                return;
            }
            if (lastDeliveredStale) {
                return;
            }
            lastDeliveredStale = true;
            try {
                listener.onViewStale(silenceMillis);
            } catch (Throwable t) {
                LOG.warn("shared discovery subscriber onViewStale failed: {}", t.getMessage());
            }
        }
    }
}
